"""Shared configuration, process accounting and small persistence helpers."""

from __future__ import annotations

import json
import os
import re
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from . import BASELINE_BUILD_TAG, MAX_CHUNK_BYTES

HEX64 = re.compile(r"^[0-9a-fA-F]{64}$")
SAFE_NAME = re.compile(r"[^A-Za-z0-9._\-]+")


def env_str(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value is not None and value != "" else default


def env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    try:
        return int(raw)
    except ValueError:
        return default


def env_bool(name: str, default: bool = False) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def now_ms() -> int:
    return int(time.time() * 1000)


def mono_ms() -> float:
    return time.monotonic() * 1000.0


def new_receipt_id() -> str:
    return "rcpt-" + uuid.uuid4().hex[:20]


def canonical_json(obj) -> bytes:
    """Deterministic JSON bytes used for the byte-identical original receipt."""
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def error_body(code: str, message: str, **extra) -> bytes:
    payload = {"error": {"code": code, "message": message, **extra}}
    return json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8")


def _read_proc_status() -> dict[str, int]:
    values: dict[str, int] = {}
    try:
        with open("/proc/self/status", "r", encoding="ascii") as fh:
            for line in fh:
                if line.startswith(("VmRSS:", "VmHWM:", "VmSize:")):
                    key, _, rest = line.partition(":")
                    parts = rest.strip().split()
                    if parts and parts[0].isdigit():
                        values[key] = int(parts[0]) * 1024  # kB -> bytes
    except OSError:
        pass
    return values


def rss_current_bytes() -> int:
    status = _read_proc_status()
    if "VmRSS" in status:
        return status["VmRSS"]
    try:
        import resource

        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    except Exception:
        return 0


def rss_peak_bytes() -> int:
    status = _read_proc_status()
    if "VmHWM" in status:
        return status["VmHWM"]
    try:
        import resource

        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    except Exception:
        return 0


def safe_dir_name(source: str) -> str:
    """Map an arbitrary non-empty source id to a filesystem-safe directory."""
    cleaned = SAFE_NAME.sub("_", source).strip("._-")
    if not cleaned:
        import hashlib

        cleaned = "src-" + hashlib.sha256(source.encode("utf-8")).hexdigest()[:16]
    return cleaned[:120]


@dataclass
class RuntimeConfig:
    role: str = "relay"
    host: str = "0.0.0.0"
    port: int = 8080
    data_dir: str = "/data"
    index_url: str = "http://127.0.0.1:8081"
    cold_url: str = "http://127.0.0.1:8082"
    receiver_name: str = "index"
    block_wait_ms: int = 15_000
    max_inflight_bytes: int = 12 * 1024 * 1024
    max_chunk_bytes: int = MAX_CHUNK_BYTES
    allow_code_patch: bool = False
    build_tag: str = BASELINE_BUILD_TAG
    pool_max_per_host: int = 128
    health_poll_ms: int = 1000

    @classmethod
    def from_env(cls, role: str) -> "RuntimeConfig":
        cfg = cls(role=role)
        cfg.host = env_str("RELAY_HOST" if role == "relay" else "RECEIVER_HOST", "0.0.0.0")
        default_port = 8080 if role == "relay" else (8081 if role == "index" else 8082)
        cfg.port = env_int("RELAY_PORT" if role == "relay" else "RECEIVER_PORT", default_port)
        cfg.data_dir = env_str("DATA_DIR", f"./.runtime/{role}")
        cfg.index_url = env_str("INDEX_URL", "http://127.0.0.1:8081")
        cfg.cold_url = env_str("COLD_URL", "http://127.0.0.1:8082")
        cfg.receiver_name = env_str("RECEIVER_NAME", role)
        cfg.block_wait_ms = env_int("RELAY_BLOCK_WAIT_MS", 15_000)
        cfg.max_inflight_bytes = env_int("RELAY_MAX_INFLIGHT_BYTES", 12 * 1024 * 1024)
        cfg.allow_code_patch = env_bool("RELAY_ALLOW_CODE_PATCH", False)
        cfg.build_tag = env_str("RELAY_BUILD_TAG", BASELINE_BUILD_TAG)
        cfg.pool_max_per_host = env_int("RELAY_POOL_MAX", 128)
        cfg.health_poll_ms = env_int("RELAY_HEALTH_POLL_MS", 1000)
        return cfg

    def endpoint_url(self, name: str) -> str:
        return self.index_url if name == "index" else self.cold_url


class JsonlJournal:
    """Append-only metadata journal; payloads are never stored by the relay."""

    def __init__(self, path: Path):
        self.path = path
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._fh = open(path, "a", encoding="utf-8")  # noqa: SIM115 - long lived

    def append(self, record: dict) -> None:
        self._fh.write(json.dumps(record, separators=(",", ":"), ensure_ascii=False) + "\n")
        self._fh.flush()

    def close(self) -> None:
        try:
            self._fh.close()
        except Exception:
            pass


def read_jsonl(path: Path):
    if not path.exists():
        return
    with open(path, "r", encoding="utf-8") as fh:
        for line in fh:
            line = line.strip()
            if not line:
                continue
            try:
                yield json.loads(line)
            except json.JSONDecodeError:
                continue
