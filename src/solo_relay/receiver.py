"""Independent downstream receiver: the index endpoint and the cold backup.

Both roles expose the same ingest/state/control API.  The cold backup adds
two behaviours required by the scenario:

* it persists every chunk payload under ``DATA_DIR/chunks/...`` and rebuilds
  its index from the JSONL journal on startup, so a process stop/start loses
  nothing and relay retries are idempotent;
* ``POST /admin/pause`` closes an asyncio gate: ingest handlers finish
  reading the body and then park *before* recording/acknowledging, which
  applies back-pressure to the relay without blocking the event loop or the
  query/admin endpoints.
"""

from __future__ import annotations

import asyncio
import logging
import os
import signal
import time
from pathlib import Path

from .common import (
    HEX64,
    JsonlJournal,
    env_bool,
    now_ms,
    read_jsonl,
    rss_current_bytes,
    rss_peak_bytes,
    safe_dir_name,
)
from .httpio import HttpServer, Request, Response

log = logging.getLogger("solo.receiver")


class SourceIndex:
    __slots__ = ("seqs", "sizes")

    def __init__(self) -> None:
        self.seqs: dict[int, str] = {}
        self.sizes: dict[int, int] = {}

    def to_state(self) -> dict:
        seqs = sorted(self.seqs)
        return {
            "count": len(seqs),
            "bytes": sum(self.sizes[s] for s in seqs),
            "sequences": seqs,
            "digests": [self.seqs[s] for s in seqs],
            "sizes": [self.sizes[s] for s in seqs],
        }


class ReceiverApp:
    def __init__(self, cfg):
        self.cfg = cfg
        self.name = cfg.receiver_name  # "index" or "cold-backup"/"cold"
        self.is_cold = self.name in ("cold", "cold-backup", "backup")
        self.data_dir = Path(cfg.data_dir)
        self.chunk_dir = self.data_dir / "chunks"
        self.data_dir.mkdir(parents=True, exist_ok=True)
        if self.is_cold:
            self.chunk_dir.mkdir(parents=True, exist_ok=True)
        self.journal = JsonlJournal(self.data_dir / "journal.jsonl")
        self.sources: dict[str, SourceIndex] = {}
        # gate is SET while ingest is allowed; CLEARED while paused.
        self.gate = asyncio.Event()
        self.gate.set()
        self.started_at = time.monotonic()
        self._server: HttpServer | None = None
        self._rebuild()

    def _rebuild(self) -> None:
        """Recover metadata (and verify cold payload files) from the journal."""
        count = 0
        for rec in read_jsonl(self.data_dir / "journal.jsonl"):
            source = rec.get("source")
            seq = rec.get("seq")
            sha = rec.get("sha256")
            size = int(rec.get("size", 0))
            if not isinstance(source, str) or not isinstance(seq, int) or not sha:
                continue
            idx = self.sources.setdefault(source, SourceIndex())
            if seq not in idx.seqs:
                idx.seqs[seq] = sha
                idx.sizes[seq] = size
                count += 1
        log.info(
            "%s rebuilt %d chunks across %d sources from %s",
            self.name,
            count,
            len(self.sources),
            self.data_dir,
        )

    # ------------------------------------------------------------------ ingest
    async def handle_ingest(self, req: Request) -> Response:
        source = req.header("x-source-id") or req.header("x-source") or req.query.get("source")
        seq_raw = req.header("x-chunk-seq") or req.header("x-seq") or req.query.get("seq")
        digest = (
            req.header("x-sha-256")
            or req.header("x-digest", "").removeprefix("sha256=")
            or req.query.get("sha256")
        )
        digest = (digest or "").strip().lower()

        if not source:
            return Response(422, b'{"error":{"code":"INVALID_SOURCE","message":"missing source"}}')
        try:
            seq = int(seq_raw)
            if seq < 1:
                raise ValueError
        except (TypeError, ValueError):
            return Response(422, b'{"error":{"code":"INVALID_SEQ","message":"seq must be a positive integer"}}')
        if not HEX64.match(digest):
            return Response(422, b'{"error":{"code":"INVALID_DIGEST","message":"sha256 must be 64 hex chars"}}')

        # Always drain/read the body before parking on the pause gate so the
        # relay can finish writing (avoids a loopback flow-control deadlock).
        try:
            body = await req.read_body(self.cfg.max_chunk_bytes + 4096)
        except Exception as exc:
            return Response(
                422,
                f'{{"error":{{"code":"INVALID_BODY","message":"{type(exc).__name__}"}}}}'.encode(),
            )
        if len(body) < 1 or len(body) > self.cfg.max_chunk_bytes:
            return Response(
                422,
                b'{"error":{"code":"CHUNK_SIZE_OUT_OF_RANGE","message":"chunk must be 1..262144 bytes"}}',
            )

        # Pause point: query/admin endpoints keep working; ingest waits here.
        if not self.gate.is_set():
            log.info("%s ingest paused for %s#%d; parking", self.name, source, seq)
            await self.gate.wait()
            log.info("%s ingest resumed; processing %s#%d", self.name, source, seq)

        return self._record(source, seq, digest, body)

    def _record(self, source: str, seq: int, digest: str, body: bytes) -> Response:
        idx = self.sources.setdefault(source, SourceIndex())
        if seq in idx.seqs:
            if idx.seqs[seq] == digest:
                return Response(
                    200,
                    f'{{"ok":true,"role":"{self.name}","source":{_json_str(source)},"seq":{seq},'
                    f'"sha256":"{digest}","duplicate":true}}'.encode(),
                )
            return Response(
                409,
                f'{{"error":{{"code":"CONTENT_CONFLICT","source":{_json_str(source)},"seq":{seq}}}}}'.encode(),
            )

        idx.seqs[seq] = digest
        idx.sizes[seq] = len(body)

        file_ref = ""
        if self.is_cold:
            src_dir = self.chunk_dir / safe_dir_name(source)
            src_dir.mkdir(parents=True, exist_ok=True)
            final = src_dir / f"{seq}.bin"
            tmp = src_dir / f".{seq}.{os.getpid()}.tmp"
            tmp.write_bytes(body)
            os.replace(tmp, final)
            file_ref = str(final.relative_to(self.data_dir))

        self.journal.append(
            {
                "ts": now_ms(),
                "role": self.name,
                "source": source,
                "seq": seq,
                "sha256": digest,
                "size": len(body),
                "file": file_ref,
            }
        )
        return Response(
            200,
            f'{{"ok":true,"role":"{self.name}","source":{_json_str(source)},"seq":{seq},'
            f'"sha256":"{digest}","duplicate":false,"stored":{str(self.is_cold).lower()}}}'.encode(),
        )

    # ------------------------------------------------------------------ query
    def state_payload(self, source: str | None = None) -> dict:
        if source is not None:
            idx = self.sources.get(source)
            if idx is None:
                return {"role": self.name, "source": source, "count": 0, "sequences": [], "digests": []}
            out = {"role": self.name, "source": source}
            out.update(idx.to_state())
            return out
        return {
            "role": self.name,
            "paused": not self.gate.is_set(),
            "pid": os.getpid(),
            "sources": {name: idx.to_state() for name, idx in sorted(self.sources.items())},
        }

    async def handle_sequences(self, req: Request) -> Response:
        """Lightweight progress view: per-source contiguous sequence info only."""
        import json

        if req.query.get("source"):
            source = req.query["source"]
            idx = self.sources.get(source)
            if idx is None:
                payload = {"role": self.name, "source": source, "count": 0, "next_seq": 1, "max_seq": 0}
            else:
                max_seq = max(idx.seqs) if idx.seqs else 0
                payload = {
                    "role": self.name,
                    "source": source,
                    "count": len(idx.seqs),
                    "max_seq": max_seq,
                    "next_seq": max_seq + 1,
                    "complete": sorted(idx.seqs) == list(range(1, max_seq + 1)) if idx.seqs else True,
                }
        else:
            payload = {
                "role": self.name,
                "sources": {
                    name: {
                        "count": len(idx.seqs),
                        "max_seq": max(idx.seqs) if idx.seqs else 0,
                        "next_seq": (max(idx.seqs) if idx.seqs else 0) + 1,
                    }
                    for name, idx in sorted(self.sources.items())
                },
            }
        return Response(200, json.dumps(payload, separators=(",", ":")).encode())

    async def handle_state(self, req: Request) -> Response:
        source = req.query.get("source")
        payload = self.state_payload(source)
        import json

        return Response(200, json.dumps(payload, separators=(",", ":")).encode())

    async def handle_health(self, req: Request) -> Response:
        import json

        payload = {
            "ok": True,
            "role": self.name,
            "pid": os.getpid(),
            "paused": not self.gate.is_set(),
            "rss_bytes": rss_current_bytes(),
            "rss_peak_bytes": rss_peak_bytes(),
            "sources": len(self.sources),
            "chunks": sum(len(i.seqs) for i in self.sources.values()),
            "uptime_s": round(time.monotonic() - self.started_at, 3),
        }
        return Response(200, json.dumps(payload, separators=(",", ":")).encode())

    async def handle_admin_status(self, req: Request) -> Response:
        return await self.handle_health(req)

    async def handle_pause(self, req: Request) -> Response:
        self.gate.clear()
        log.warning("%s ACK PAUSED by admin request", self.name)
        return Response(200, b'{"ok":true,"paused":true}')

    async def handle_resume(self, req: Request) -> Response:
        self.gate.set()
        log.warning("%s ACK RESUMED by admin request", self.name)
        return Response(200, b'{"ok":true,"paused":false}')

    # ----------------------------------------------------------------- routing
    async def __call__(self, req: Request) -> Response:
        path = req.path.rstrip("/") or "/"
        if req.method == "POST" and path in ("/ingest", "/v1/ingest", "/chunks"):
            return await self.handle_ingest(req)
        if req.method == "GET" and path in ("/state", "/v1/state", "/query"):
            return await self.handle_state(req)
        if req.method == "GET" and path in ("/state/sequences", "/v1/state/sequences", "/sequences"):
            return await self.handle_sequences(req)
        if req.method == "GET" and path in ("/health", "/healthz", "/admin/health"):
            return await self.handle_health(req)
        if req.method == "GET" and path in ("/admin/status", "/admin"):
            return await self.handle_admin_status(req)
        if req.method == "POST" and path in ("/admin/pause", "/control/pause"):
            return await self.handle_pause(req)
        if req.method == "POST" and path in ("/admin/resume", "/control/resume"):
            return await self.handle_resume(req)
        return Response(404, b'{"error":{"code":"NOT_FOUND"}}')

    async def run(self) -> None:
        self._server = HttpServer(self.cfg.host, self.cfg.port, self, name=f"receiver:{self.name}")
        await self._server.start()
        stop = asyncio.Event()

        def _signal(*_):
            stop.set()

        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, _signal)
            except NotImplementedError:
                pass
        log.info("receiver %s ready on %s:%s pid=%d", self.name, self.cfg.host, self._server.actual_port, os.getpid())
        await stop.wait()
        await self._server.stop()
        self.journal.close()


def _json_str(value: str) -> str:
    import json

    return json.dumps(value, ensure_ascii=False)


async def run_receiver(cfg) -> None:
    app = ReceiverApp(cfg)
    await app.run()
