"""The capture-chunk relay API.

Pipeline semantics (see task statement):

* uploads are keyed by a non-empty ``source`` and a per-source ``seq`` that
  must start at 1 and increase by exactly 1;
* payloads are 1 B..256 KiB and the claimed SHA-256 must match;
* invalid requests / sequence gaps / digest mismatches -> 422;
* the same ``(source, seq)`` with the same content returns the *byte-for-byte
  original receipt* and is never re-delivered;
* the same ``(source, seq)`` with different content -> 409;
* accepted chunks are dispatched in per-source order to BOTH the index and
  the cold backup.  One ordered dispatcher per source advances only after the
  current chunk has been acknowledged by both endpoints, so a stalled cold
  backup also stops the index from receiving later chunks;
* upload responses wait on delivery with a bounded deadline; while waiting
  they are counted as blocked requests and the read-only diagnostics endpoint
  reports the stall without touching the pipeline.
"""

from __future__ import annotations

import asyncio
import importlib.util
import json
import logging
import os
import signal
import time
import types
from dataclasses import dataclass, field
from pathlib import Path

from . import BASELINE_BUILD_TAG, SHA256_RE
from .common import (
    JsonlJournal,
    RuntimeConfig,
    canonical_json,
    error_body,
    mono_ms,
    new_receipt_id,
    now_ms,
    rss_current_bytes,
    rss_peak_bytes,
)
from .httpio import HttpError, HttpServer, PooledHttpClient, Request, Response

log = logging.getLogger("solo.relay")

HTTP_BODY_LIMIT = 2 * 1024 * 1024  # JSON envelope with base64 of a max chunk


class ByteGate:
    """Bytes-level concurrency cap for request bodies being handled."""

    def __init__(self, capacity: int):
        self.capacity = capacity
        self.used = 0
        self._cond = asyncio.Condition()

    async def acquire(self, n: int) -> None:
        if n <= 0:
            return
        async with self._cond:
            while self.used + n > self.capacity:
                await self._cond.wait()
            self.used += n

    async def release(self, n: int) -> None:
        if n <= 0:
            return
        async with self._cond:
            self.used = max(0, self.used - n)
            self._cond.notify_all()


@dataclass
class ReceiptRecord:
    seq: int
    sha256: str
    size: int
    body: bytes
    accepted_mono: float


@dataclass
class SourceState:
    name: str
    next_seq: int = 1
    records: dict[int, ReceiptRecord] = field(default_factory=dict)
    queue: asyncio.Queue | None = None
    dispatcher: asyncio.Task | None = None


@dataclass
class Waiter:
    id: int
    source: str
    seq: int
    size: int
    started_mono: float


@dataclass
class InflightOp:
    source: str
    seq: int
    size: int
    started_mono: float
    attempts: int = 0


@dataclass
class Job:
    source: str
    seq: int
    sha256: str
    size: int
    payload: bytes
    receipt_body: bytes
    done: asyncio.Event
    enqueued_mono: float


class RelayApp:
    def __init__(self, cfg: RuntimeConfig):
        self.cfg = cfg
        self.pid = os.getpid()
        self.initial_build_tag = cfg.build_tag
        self.initial_block_wait_ms = cfg.block_wait_ms
        self.build_tag = cfg.build_tag
        self.patch: types.ModuleType | None = None
        self.patch_name: str | None = None

        self.sources: dict[str, SourceState] = {}
        self.waiters: dict[int, Waiter] = {}
        self._waiter_seq = 0

        # Per endpoint ("index", "cold-backup") accounting.
        self.acked_seq: dict[str, dict[str, int]] = {"index": {}, "cold-backup": {}}
        self.unacked_bytes: dict[str, dict[str, int]] = {"index": {}, "cold-backup": {}}
        self.pending_since: dict[str, dict[str, float]] = {"index": {}, "cold-backup": {}}
        self.inflight: dict[str, dict[tuple[str, int], InflightOp]] = {
            "index": {},
            "cold-backup": {},
        }
        self.ep_health: dict[str, dict] = {
            "index": {"reachable": None, "paused": None},
            "cold-backup": {"reachable": None, "paused": None},
        }

        self.accepted_chunks = 0
        self.accepted_bytes = 0
        self.started_mono = time.monotonic()

        self.gate = ByteGate(cfg.max_inflight_bytes)
        self.pool = PooledHttpClient(max_per_host=cfg.pool_max_per_host)
        self.journal = JsonlJournal(Path(cfg.data_dir) / "relay-journal.jsonl")
        self._server: HttpServer | None = None
        self._poller: asyncio.Task | None = None
        self._stop = asyncio.Event()

    # ------------------------------------------------------------------ helpers
    def endpoint_name(self, url: str) -> str:
        if url == self.cfg.index_url:
            return "index"
        if url == self.cfg.cold_url:
            return "cold-backup"
        return "unknown"

    def _get_source(self, name: str) -> SourceState:
        src = self.sources.get(name)
        if src is None:
            src = SourceState(name=name)
            src.queue = asyncio.Queue()
            src.dispatcher = asyncio.create_task(self._dispatch(name), name=f"dispatch:{name}")
            self.sources[name] = src
        return src

    def _receipt_extra(self, meta: dict) -> dict:
        if self.patch is not None:
            hook = getattr(self.patch, "receipt_extra", None)
            if callable(hook):
                try:
                    extra = hook(meta)
                    if isinstance(extra, dict):
                        return {str(k): v for k, v in extra.items()}
                except Exception:
                    log.exception("hotfix receipt_extra failed")
        return {}

    def _add_unacked(self, ep: str, source: str, size: int) -> None:
        bucket = self.unacked_bytes[ep]
        was_zero = bucket.get(source, 0) <= 0
        bucket[source] = bucket.get(source, 0) + size
        if was_zero:
            self.pending_since[ep][source] = mono_ms()

    def _ack_unacked(self, ep: str, source: str, seq: int, size: int) -> None:
        acked = self.acked_seq[ep]
        if seq > acked.get(source, 0):
            acked[source] = seq
        bucket = self.unacked_bytes[ep]
        bucket[source] = max(0, bucket.get(source, 0) - size)
        if bucket[source] == 0:
            bucket.pop(source, None)
            self.pending_since[ep].pop(source, None)

    # ------------------------------------------------------------------ upload
    async def handle_chunk(self, req: Request) -> Response:
        ctype = (req.header("content-type") or "").split(";", 1)[0].strip().lower()
        cl_raw = req.header("content-length")
        try:
            cl = int(cl_raw) if cl_raw is not None else 0
        except ValueError:
            cl = 0
        credit_n = min(max(cl, 0), HTTP_BODY_LIMIT)
        await self.gate.acquire(credit_n)
        body = b""
        try:
            try:
                body = await req.read_body(HTTP_BODY_LIMIT)
            except Exception as exc:
                return Response(
                    413 if "too large" in str(exc) else 400,
                    error_body("INVALID_BODY", f"cannot read request body: {type(exc).__name__}"),
                )

            source = (
                req.header("x-source-id")
                or req.header("x-source")
                or req.query.get("source")
                or ""
            )
            seq_raw = (
                req.header("x-chunk-seq")
                or req.header("x-seq")
                or req.query.get("seq")
                or ""
            )
            digest = (
                req.header("x-sha-256")
                or (req.header("x-digest") or "").removeprefix("sha256=")
                or req.query.get("sha256")
                or ""
            )

            payload = body
            if ctype == "application/json" or (body[:1] == b"{" and ctype in ("", "text/plain") and b'"data' in body[:200]):
                parsed = self._parse_json_envelope(body)
                if isinstance(parsed, Response):
                    return parsed
                env_source, env_seq, env_digest, payload = parsed
                source = source or env_source
                seq_raw = seq_raw or env_seq
                digest = digest or env_digest

            source = source.strip() if isinstance(source, str) else ""
            digest = digest.strip().lower()
            if not source:
                return Response(422, error_body("INVALID_SOURCE", "source must be a non-empty string"))
            if len(source) > 256:
                return Response(422, error_body("INVALID_SOURCE", "source too long (max 256)"))

            try:
                seq = int(str(seq_raw).strip())
                if seq < 1:
                    raise ValueError
            except (TypeError, ValueError):
                return Response(422, error_body("INVALID_SEQ", "seq must be an integer >= 1"))

            if not SHA256_RE.match(digest):
                return Response(
                    422,
                    error_body("INVALID_DIGEST", "sha256 must be 64 lowercase/uppercase hex characters"),
                )

            size = len(payload)
            if size < 1:
                return Response(422, error_body("EMPTY_CHUNK", "chunk payload must be at least 1 byte"))
            if size > self.cfg.max_chunk_bytes:
                return Response(
                    422,
                    error_body(
                        "CHUNK_TOO_LARGE",
                        f"chunk payload {size} bytes exceeds max {self.cfg.max_chunk_bytes}",
                    ),
                )

            import hashlib

            actual = hashlib.sha256(payload).hexdigest()
            if actual != digest:
                return Response(
                    422,
                    error_body(
                        "DIGEST_MISMATCH",
                        "claimed sha256 does not match payload",
                        claimed=digest,
                        actual=actual,
                    ),
                )

            return await self._admit(source, seq, digest, size, payload)
        finally:
            await self.gate.release(credit_n)
    def _parse_json_envelope(self, body: bytes):
        try:
            data = json.loads(body.decode("utf-8"))
        except Exception:
            return Response(400, error_body("INVALID_JSON", "body is not valid JSON"))
        if not isinstance(data, dict):
            return Response(422, error_body("INVALID_REQUEST", "JSON envelope must be an object"))
        source = str(data.get("source") or data.get("source_id") or "")
        seq = data.get("seq")
        digest = str(data.get("sha256") or data.get("digest") or "")
        encoded = data.get("data_b64")
        if encoded is None:
            encoded = data.get("data")
        if isinstance(encoded, str):
            import base64

            try:
                payload = base64.b64decode(encoded, validate=True)
            except Exception:
                return Response(422, error_body("INVALID_DATA", "data must be base64"))
        else:
            hex_data = data.get("data_hex")
            if isinstance(hex_data, str):
                try:
                    payload = bytes.fromhex(hex_data)
                except ValueError:
                    return Response(422, error_body("INVALID_DATA", "data_hex must be hex"))
            else:
                return Response(422, error_body("INVALID_DATA", "JSON envelope needs data_b64/data"))
        return source, (str(seq) if seq is not None else ""), digest, payload

    async def _admit(self, source: str, seq: int, digest: str, size: int, payload: bytes) -> Response:
        """Validate the per-source sequence state, dedupe and enqueue."""
        src = self.sources.get(source)
        if src is not None and seq in src.records:
            record = src.records[seq]
            if record.sha256 == digest and record.size == size:
                # Exact retransmit: return the original receipt, never re-dispatch.
                log.debug("retransmit %s#%d -> original receipt", source, seq)
                return Response(200, record.body)
            return Response(
                409,
                error_body(
                    "CONTENT_CONFLICT",
                    f"source {source!r} seq {seq} already accepted with different content",
                    source=source,
                    seq=seq,
                ),
            )

        expected = src.next_seq if src is not None else 1
        if seq != expected:
            return Response(
                422,
                error_body(
                    "SEQUENCE_GAP",
                    f"expected seq {expected} for source {source!r}, got {seq}",
                    source=source,
                    expected=expected,
                    received=seq,
                ),
            )

        src = self._get_source(source)
        # _get_source may have created the state; re-check under the same
        # synchronous section (no await between checks above and here).
        if seq in src.records:
            record = src.records[seq]
            if record.sha256 == digest:
                return Response(200, record.body)
            return Response(409, error_body("CONTENT_CONFLICT", "conflict"))
        if seq != src.next_seq:
            return Response(422, error_body("SEQUENCE_GAP", "sequence state changed"))

        receipt = {
            "receipt_id": new_receipt_id(),
            "source": source,
            "seq": seq,
            "sha256": digest,
            "size": size,
            "accepted_at": now_ms(),
            "build_tag": self.build_tag,
        }
        receipt.update(self._receipt_extra({"source": source, "seq": seq, "sha256": digest, "size": size}))
        receipt_body = canonical_json(receipt)
        record = ReceiptRecord(seq=seq, sha256=digest, size=size, body=receipt_body, accepted_mono=mono_ms())
        src.records[seq] = record
        src.next_seq = seq + 1

        self.accepted_chunks += 1
        self.accepted_bytes += size
        for ep in ("index", "cold-backup"):
            self._add_unacked(ep, source, size)

        self.journal.append(
            {
                "ts": now_ms(),
                "source": source,
                "seq": seq,
                "sha256": digest,
                "size": size,
                "receipt_id": receipt["receipt_id"],
            }
        )

        job = Job(
            source=source,
            seq=seq,
            sha256=digest,
            size=size,
            payload=payload,
            receipt_body=receipt_body,
            done=asyncio.Event(),
            enqueued_mono=mono_ms(),
        )
        assert src.queue is not None
        src.queue.put_nowait(job)
        log.debug(
            "accepted %s#%d %d bytes sha=%s -> receipt %s (waiters=%d)",
            source,
            seq,
            size,
            digest[:12],
            receipt["receipt_id"],
            len(self.waiters),
        )
        return await self._await_delivery(job)

    async def _await_delivery(self, job: Job) -> Response:
        """Register the POST as a blocked waiter and wait for dual delivery."""
        self._waiter_seq += 1
        waiter = Waiter(
            id=self._waiter_seq,
            source=job.source,
            seq=job.seq,
            size=job.size,
            started_mono=mono_ms(),
        )
        self.waiters[waiter.id] = waiter
        timeout_s = max(0.05, self.cfg.block_wait_ms / 1000.0)
        try:
            try:
                await asyncio.wait_for(job.done.wait(), timeout=timeout_s)
            except asyncio.TimeoutError:
                waited = mono_ms() - waiter.started_mono
                log.warning(
                    "upload %s#%d blocked after %.0fms (cold pause/stall); returning 504, delivery continues",
                    job.source,
                    job.seq,
                    waited,
                )
                return Response(
                    504,
                    error_body(
                        "DELIVERY_WAIT_TIMEOUT",
                        "chunk accepted but downstream delivery did not complete in time",
                        source=job.source,
                        seq=job.seq,
                        wait_ms=int(waited),
                        block_wait_ms=self.cfg.block_wait_ms,
                    ),
                    headers={"Retry-After": "1"},
                )
            return Response(200, job.receipt_body)
        finally:
            self.waiters.pop(waiter.id, None)

    # ---------------------------------------------------------------- dispatch
    async def _dispatch(self, source: str) -> None:
        src = self.sources[source]
        assert src.queue is not None
        while True:
            job = await src.queue.get()
            try:
                await self._deliver_both(job)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("dispatch %s#%d failed", source, job.seq)
                await asyncio.sleep(0.2)
            finally:
                src.queue.task_done()

    async def _deliver_both(self, job: Job) -> None:
        await asyncio.gather(
            self._deliver_one("index", self.cfg.index_url, job),
            self._deliver_one("cold-backup", self.cfg.cold_url, job),
        )
        job.done.set()

    async def _deliver_one(self, ep: str, base_url: str, job: Job) -> None:
        url = base_url.rstrip("/") + "/ingest"
        key = (job.source, job.seq)
        op = InflightOp(source=job.source, seq=job.seq, size=job.size, started_mono=mono_ms())
        self.inflight[ep][key] = op
        try:
            while True:
                op.attempts += 1
                try:
                    resp = await self.pool.request(
                        url,
                        method="POST",
                        headers={
                            "X-Source-Id": job.source,
                            "X-Chunk-Seq": str(job.seq),
                            "X-SHA-256": job.sha256,
                            "X-Relay-Pid": str(self.pid),
                        },
                        body=job.payload,
                        read_timeout=None,  # a paused backup intentionally never answers
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.warning("deliver %s %s#%d transport error: %s; retrying", ep, job.source, job.seq, exc)
                    await asyncio.sleep(0.2)
                    continue

                if resp.status == 200:
                    self._ack_unacked(ep, job.source, job.seq, job.size)
                    log.debug("delivered %s %s#%d (attempt %d)", ep, job.source, job.seq, op.attempts)
                    return
                if resp.status == 409:
                    # Idempotent receivers only 409 on real divergence; retry
                    # would not help, but never drop an accepted chunk: keep
                    # retrying so an operator can repair the endpoint.
                    log.error("deliver %s %s#%d got 409 conflict; retrying", ep, job.source, job.seq)
                    await asyncio.sleep(1.0)
                    continue
                log.warning(
                    "deliver %s %s#%d unexpected status %d: %s; retrying",
                    ep,
                    job.source,
                    job.seq,
                    resp.status,
                    resp.body[:200],
                )
                await asyncio.sleep(0.2)
        finally:
            self.inflight[ep].pop(key, None)

    # ------------------------------------------------------------- diagnostics
    def diagnostics(self) -> dict:
        now = mono_ms()
        waiter_items = []
        max_wait = 0
        for w in self.waiters.values():
            age = int(now - w.started_mono)
            max_wait = max(max_wait, age)
            waiter_items.append(
                {"id": w.id, "source": w.source, "seq": w.seq, "size": w.size, "wait_ms": age}
            )
        waiter_items.sort(key=lambda x: x["wait_ms"], reverse=True)

        endpoints_out: dict[str, dict] = {}
        slow_name = None
        slow_age = -1.0
        for ep in ("index", "cold-backup"):
            per_source: dict[str, dict] = {}
            ep_backlog = 0
            ep_oldest = None
            ep_stall_age = 0.0

            source_names = set(self.sources.keys())
            source_names.update(self.unacked_bytes[ep].keys())
            source_names.update(self.acked_seq[ep].keys())
            for name in source_names:
                src = self.sources.get(name)
                accepted_max = src.next_seq - 1 if src is not None else self.acked_seq[ep].get(name, 0)
                acked = self.acked_seq[ep].get(name, 0)
                earliest_seq = acked + 1 if acked < accepted_max else None
                backlog = self.unacked_bytes[ep].get(name, 0)
                if backlog:
                    ep_backlog += backlog
                since = self.pending_since[ep].get(name)
                age = (now - since) if since is not None else 0.0
                if age > ep_stall_age:
                    ep_stall_age = age
                if earliest_seq is not None and ep_oldest is None:
                    # Prefer the earliest seq number; ties broken by age below.
                    ep_oldest = {"source": name, "seq": earliest_seq, "backlog_bytes": backlog, "age_ms": int(age)}
                if earliest_seq is not None or backlog:
                    per_source[name] = {
                        "acked_seq": acked,
                        "accepted_max_seq": accepted_max,
                        "earliest_unacked_seq": earliest_seq,
                        "backlog_bytes": backlog,
                        "pending_age_ms": int(age),
                    }

            inflight_items = []
            for op in self.inflight[ep].values():
                age = now - op.started_mono
                ep_stall_age = max(ep_stall_age, age)
                inflight_items.append(
                    {
                        "source": op.source,
                        "seq": op.seq,
                        "size": op.size,
                        "waiting_ms": int(age),
                        "attempts": op.attempts,
                    }
                )
            inflight_items.sort(key=lambda x: x["waiting_ms"], reverse=True)

            health = self.ep_health[ep]
            endpoints_out[ep] = {
                "url": self.cfg.endpoint_url(ep),
                "reachable": health.get("reachable"),
                "paused": health.get("paused"),
                "backlog_bytes": ep_backlog,
                "earliest_unacked": ep_oldest,
                "oldest_stall_ms": int(ep_stall_age),
                "inflight": inflight_items,
                "sources": per_source,
            }
            if ep_backlog > 0 and ep_stall_age > slow_age:
                slow_age = ep_stall_age
                slow_name = ep

        queue_depth = sum(s.queue.qsize() for s in self.sources.values() if s.queue is not None)
        return {
            "ok": True,
            "pid": self.pid,
            "rss_bytes": rss_current_bytes(),
            "rss_peak_bytes": rss_peak_bytes(),
            "build_tag": self.build_tag,
            "code_patch": self.patch_name,
            "uptime_s": round(time.monotonic() - self.started_mono, 3),
            "slow_endpoint": slow_name,
            "endpoints": endpoints_out,
            "blocked_requests": {
                "count": len(self.waiters),
                "max_wait_ms": max_wait,
                "requests": waiter_items[:64],
            },
            "accepted": {
                "sources": len(self.sources),
                "chunks": self.accepted_chunks,
                "bytes": self.accepted_bytes,
            },
            "queue_depth": queue_depth,
            "config": {
                "block_wait_ms": self.cfg.block_wait_ms,
                "max_inflight_bytes": self.cfg.max_inflight_bytes,
                "max_chunk_bytes": self.cfg.max_chunk_bytes,
            },
            "time_ms": now_ms(),
        }

    # ------------------------------------------------------------- admin ops
    async def handle_diagnostics(self, req: Request) -> Response:
        return Response(200, canonical_json(self.diagnostics()))

    async def handle_health(self, req: Request) -> Response:
        return Response(
            200,
            canonical_json(
                {
                    "ok": True,
                    "role": "relay",
                    "pid": self.pid,
                    "rss_bytes": rss_current_bytes(),
                    "rss_peak_bytes": rss_peak_bytes(),
                    "build_tag": self.build_tag,
                    "accepted_chunks": self.accepted_chunks,
                    "blocked": len(self.waiters),
                }
            ),
        )

    async def handle_hotfix(self, req: Request) -> Response:
        try:
            data = json.loads((await req.read_body(1 << 16)).decode("utf-8") or "{}")
        except Exception:
            return Response(400, error_body("INVALID_JSON", "hotfix body must be JSON"))
        applied = {}
        if "build_tag" in data and data["build_tag"] is not None:
            tag = str(data["build_tag"])[:80]
            self.build_tag = tag
            applied["build_tag"] = tag
        if "block_wait_ms" in data and data["block_wait_ms"] is not None:
            try:
                value = int(data["block_wait_ms"])
            except (TypeError, ValueError):
                return Response(422, error_body("INVALID_CONFIG", "block_wait_ms must be an integer"))
            if not 50 <= value <= 300_000:
                return Response(422, error_body("INVALID_CONFIG", "block_wait_ms must be in [50,300000]"))
            self.cfg.block_wait_ms = value
            applied["block_wait_ms"] = value
        if "note" in data:
            applied["note"] = str(data["note"])[:200]
        log.warning("HOTFIX applied in-process (pid=%d): %s", self.pid, applied)
        return Response(
            200,
            canonical_json({"ok": True, "pid": self.pid, "applied": applied, "build_tag": self.build_tag}),
        )

    async def handle_rollback(self, req: Request) -> Response:
        self.build_tag = self.initial_build_tag
        self.cfg.block_wait_ms = self.initial_block_wait_ms
        if self.patch is not None:
            self.patch = None
            self.patch_name = None
        log.warning("ROLLBACK to initial policy in-process (pid=%d)", self.pid)
        return Response(
            200,
            canonical_json(
                {
                    "ok": True,
                    "pid": self.pid,
                    "build_tag": self.build_tag,
                    "block_wait_ms": self.cfg.block_wait_ms,
                    "code_patch": None,
                }
            ),
        )

    async def handle_code_patch(self, req: Request) -> Response:
        if not self.cfg.allow_code_patch:
            return Response(
                403,
                error_body("CODE_PATCH_DISABLED", "set RELAY_ALLOW_CODE_PATCH=1 to enable in-process code hotfix"),
            )
        try:
            data = json.loads((await req.read_body(1 << 20)).decode("utf-8") or "{}")
            source = data["source"]
            if not isinstance(source, str) or not source.strip():
                raise ValueError("source required")
        except Exception as exc:
            return Response(400, error_body("INVALID_PATCH", f"invalid patch request: {exc}"))
        module = types.ModuleType("solo_hotpatch_" + str(now_ms()))
        module.__dict__["__name__"] = "solo_hotpatch"
        try:
            exec(compile(source, "<online-hotfix>", "exec"), module.__dict__)  # noqa: S102
        except Exception as exc:
            log.exception("hotfix patch failed to compile/exec")
            return Response(422, error_body("PATCH_ERROR", f"{type(exc).__name__}: {exc}"))
        self.patch = module
        self.patch_name = getattr(module, "PATCH_ID", "inline-patch")
        tag = getattr(module, "BUILD_TAG", None)
        if isinstance(tag, str) and tag:
            self.build_tag = tag[:80]
        log.warning("CODE HOTFIX loaded in-process (pid=%d, patch=%s)", self.pid, self.patch_name)
        return Response(
            200,
            canonical_json(
                {
                    "ok": True,
                    "pid": self.pid,
                    "patch": self.patch_name,
                    "build_tag": self.build_tag,
                    "receipt_extra": callable(getattr(module, "receipt_extra", None)),
                }
            ),
        )

    async def handle_receipt_lookup(self, req: Request) -> Response:
        # /admin/receipts/<source>/<seq>
        parts = [p for p in req.path.split("/") if p]
        source = None
        seq = None
        if len(parts) >= 4 and parts[0] == "admin" and parts[1] == "receipts":
            source = parts[2]
            try:
                seq = int(parts[3])
            except ValueError:
                return Response(400, error_body("INVALID_SEQ", "bad seq"))
        else:
            source = req.query.get("source")
            try:
                seq = int(req.query.get("seq", ""))
            except (TypeError, ValueError):
                return Response(400, error_body("INVALID_SEQ", "seq required"))
        src = self.sources.get(source or "")
        record = src.records.get(seq) if src else None
        if record is None:
            return Response(404, error_body("RECEIPT_NOT_FOUND", f"no receipt for {source}#{seq}"))
        return Response(200, record.body)

    # ------------------------------------------------------------- health poll
    async def health_poll_loop(self) -> None:
        while not self._stop.is_set():
            for ep, url in (("index", self.cfg.index_url), ("cold-backup", self.cfg.cold_url)):
                try:
                    resp = await self.pool.request(
                        url.rstrip("/") + "/admin/status",
                        method="GET",
                        read_timeout=0.8,
                    )
                    if resp.status != 200:
                        raise HttpError(f"status {resp.status}")
                    data = resp.json()
                    self.ep_health[ep] = {
                        "reachable": True,
                        "status": resp.status,
                        "paused": bool(data.get("paused")),
                        "pid": data.get("pid"),
                        "checked_at": now_ms(),
                    }
                except Exception as exc:
                    self.ep_health[ep] = {
                        "reachable": False,
                        "paused": None,
                        "error": type(exc).__name__,
                        "checked_at": now_ms(),
                    }
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.cfg.health_poll_ms / 1000.0)
            except asyncio.TimeoutError:
                pass

    # ----------------------------------------------------------------- routing
    async def __call__(self, req: Request) -> Response:
        path = req.path.rstrip("/") or "/"
        try:
            if req.method == "POST" and path in ("/v1/chunks", "/chunks", "/api/v1/chunks", "/api/chunks"):
                resp = await self.handle_chunk(req)
            elif req.method == "GET" and path in ("/admin/diagnostics", "/diagnostics", "/api/diagnostics"):
                resp = await self.handle_diagnostics(req)
            elif req.method == "GET" and path in ("/admin/health", "/health", "/healthz"):
                resp = await self.handle_health(req)
            elif req.method == "POST" and path in ("/admin/hotfix", "/hotfix"):
                resp = await self.handle_hotfix(req)
            elif req.method == "POST" and path in ("/admin/rollback", "/rollback"):
                resp = await self.handle_rollback(req)
            elif req.method == "POST" and path in ("/admin/hotfix/code", "/admin/hotfix-code"):
                resp = await self.handle_code_patch(req)
            elif req.method == "GET" and (
                path.startswith("/admin/receipts/") or path in ("/v1/receipts", "/admin/receipts")
            ):
                resp = await self.handle_receipt_lookup(req)
            elif req.method == "GET" and path == "/":
                resp = Response(
                    200,
                    canonical_json(
                        {
                            "service": "solo-relay",
                            "version": "1.0.0",
                            "build_tag": self.build_tag,
                            "endpoints": [
                                "POST /v1/chunks",
                                "GET /admin/diagnostics",
                                "GET /admin/health",
                                "POST /admin/hotfix",
                                "POST /admin/rollback",
                                "POST /admin/hotfix/code",
                                "GET /admin/receipts/{source}/{seq}",
                            ],
                        }
                    ),
                )
            else:
                resp = Response(404, error_body("NOT_FOUND", f"no route for {req.method} {path}"))
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("relay route error %s %s", req.method, path)
            resp = Response(500, error_body("INTERNAL_ERROR", "relay handler raised"))
        resp.headers["X-Relay-Build"] = self.build_tag
        resp.headers["X-Relay-Pid"] = str(self.pid)
        return resp

    async def run(self) -> None:
        Path(self.cfg.data_dir).mkdir(parents=True, exist_ok=True)
        self._server = HttpServer(self.cfg.host, self.cfg.port, self, name="relay")
        await self._server.start()
        self._poller = asyncio.create_task(self.health_poll_loop(), name="health-poller")

        def _signal(*_):
            self._stop.set()

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, _signal)
            except NotImplementedError:
                pass

        log.info(
            "relay ready on %s:%s pid=%d build=%s index=%s cold=%s block_wait=%sms",
            self.cfg.host,
            self._server.actual_port,
            self.pid,
            self.build_tag,
            self.cfg.index_url,
            self.cfg.cold_url,
            self.cfg.block_wait_ms,
        )
        await self._stop.wait()

        log.info("relay shutting down")
        for task in list(self.sources.values()):
            if task.dispatcher is not None:
                task.dispatcher.cancel()
        if self._poller is not None:
            self._poller.cancel()
        await self.pool.aclose()
        await self._server.stop()
        self.journal.close()


async def run_relay(cfg: RuntimeConfig) -> None:
    app = RelayApp(cfg)
    await app.run()
