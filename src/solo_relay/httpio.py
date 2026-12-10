"""Minimal, dependency-free HTTP/1.1 server and pooled client.

The implementation is deliberately small and explicit:

* the server speaks keep-alive, reads exactly the declared body and never
  buffers more than the caller asks for;
* the client keeps a small pool of keep-alive connections per host and can
  wait indefinitely for a response (the cold backup's pause gate parks
  ingest handlers on purpose).

It is written for the local loopback traffic of this task, not for the
public internet.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from urllib.parse import parse_qsl, urlsplit

log = logging.getLogger("solo.httpio")

REASONS = {
    200: "OK",
    201: "Created",
    202: "Accepted",
    204: "No Content",
    400: "Bad Request",
    401: "Unauthorized",
    404: "Not Found",
    405: "Method Not Allowed",
    409: "Conflict",
    413: "Payload Too Large",
    422: "Unprocessable Entity",
    500: "Internal Server Error",
    502: "Bad Gateway",
    503: "Service Unavailable",
    504: "Gateway Timeout",
}


class HttpError(Exception):
    """Base class for HTTP transport/parsing failures."""


class BodyTooLarge(HttpError):
    def __init__(self, size: int, limit: int):
        super().__init__(f"body {size} exceeds limit {limit}")
        self.size = size
        self.limit = limit


@dataclass
class Request:
    method: str
    target: str
    headers: dict[str, str]
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter

    def __post_init__(self) -> None:
        if isinstance(self.headers, dict):
            self.headers = {k.lower(): v for k, v in self.headers.items()}
        else:
            self.headers = {k.lower(): v for k, v in self.headers}
        if "?" in self.target:
            path, query = self.target.split("?", 1)
            self.path = path
            self.query = dict(parse_qsl(query, keep_blank_values=True))
        else:
            self.path = self.target
            self.query = {}

    def header(self, name: str, default: str | None = None) -> str | None:
        return self.headers.get(name.lower(), default)

    async def read_body(self, limit: int) -> bytes:
        """Read the request body, enforcing ``limit`` decoded bytes."""
        te = self.header("transfer-encoding", "") or ""
        if "chunked" in te.lower():
            return await self._read_chunked(limit)
        cl = self.header("content-length")
        if cl is None or cl == "":
            return b""
        try:
            n = int(cl)
        except ValueError as exc:
            raise HttpError(f"bad content-length: {cl!r}") from exc
        if n < 0:
            raise HttpError(f"negative content-length: {n}")
        if n > limit:
            raise BodyTooLarge(n, limit)
        if n == 0:
            return b""
        return await self.reader.readexactly(n)

    async def _read_chunked(self, limit: int) -> bytes:
        out = bytearray()
        total = 0
        while True:
            size_line = await self.reader.readuntil(b"\r\n")
            size_field = size_line.split(b";", 1)[0].strip()
            try:
                size = int(size_field, 16)
            except ValueError as exc:
                raise HttpError("bad chunk size") from exc
            if size == 0:
                # Last chunk, optionally followed by trailers, terminated by CRLF.
                await self.reader.readuntil(b"\r\n")
                break
            chunk = await self.reader.readexactly(size)
            total += size
            if total > limit:
                raise BodyTooLarge(total, limit)
            out.extend(chunk)
            await self.reader.readexactly(2)  # trailing CRLF
        return bytes(out)


@dataclass
class Response:
    status: int = 200
    body: bytes = b""
    headers: dict[str, str] = field(default_factory=dict)
    content_type: str = "application/json; charset=utf-8"

    def __post_init__(self) -> None:
        if isinstance(self.body, str):
            self.body = self.body.encode("utf-8")
        lowered = {k.lower() for k in self.headers}
        if "content-type" not in lowered:
            self.headers["Content-Type"] = self.content_type


Handler = callable  # type: ignore[misc]


class HttpServer:
    """A small asyncio HTTP/1.1 server with keep-alive support."""

    def __init__(self, host: str, port: int, handler, name: str = "http"):
        self.host = host
        self.port = port
        self.handler = handler
        self.name = name
        self._server: asyncio.AbstractServer | None = None
        self._actual_port: int = port

    @property
    def actual_port(self) -> int:
        return self._actual_port

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._connection,
            self.host,
            self.port,
            limit=1 << 20,
        )
        sockets = self._server.sockets or []
        if sockets and self.port == 0:
            self._actual_port = sockets[0].getsockname()[1]
        log.info("%s listening on %s:%s", self.name, self.host, self._actual_port)

    async def serve_forever(self) -> None:
        assert self._server is not None
        await self._server.serve_forever()

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            while True:
                try:
                    head = await reader.readuntil(b"\r\n\r\n")
                except asyncio.IncompleteReadError:
                    return
                except asyncio.LimitOverrunError:
                    return
                except (ConnectionResetError, BrokenPipeError):
                    return

                try:
                    text = head.decode("iso-8859-1")
                    lines = text.split("\r\n")
                    method, target, version = lines[0].split(" ", 2)
                    raw_headers: list[tuple[str, str]] = []
                    for line in lines[1:]:
                        if not line:
                            continue
                        key, value = line.split(":", 1)
                        raw_headers.append((key.strip(), value.strip()))
                    req = Request(method, target, raw_headers, reader, writer)
                except Exception:
                    log.exception("malformed HTTP request")
                    await self._write_response(writer, Response(400, b'{"error":{"code":"BAD_REQUEST"}}'), False)
                    return

                conn = (req.header("connection") or "").lower()
                keep_alive = (version == "HTTP/1.1" and "close" not in conn) or (
                    version == "HTTP/1.0" and "keep-alive" in conn
                )

                try:
                    resp = await self.handler(req)
                    if resp is None:
                        resp = Response(500, b'{"error":{"code":"INTERNAL"}}')
                except BodyTooLarge as exc:
                    log.warning("%s body too large: %s", self.name, exc)
                    resp = Response(
                        413,
                        b'{"error":{"code":"PAYLOAD_TOO_LARGE","message":"request body too large"}}',
                    )
                    keep_alive = False
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("%s handler error", self.name)
                    resp = Response(
                        500,
                        b'{"error":{"code":"INTERNAL_ERROR","message":"handler raised"}}',
                    )
                    keep_alive = False

                try:
                    await self._write_response(writer, resp, keep_alive)
                except (ConnectionResetError, BrokenPipeError):
                    return

                if not keep_alive:
                    return
        except (ConnectionResetError, BrokenPipeError, RuntimeError):
            return
        finally:
            try:
                writer.close()
            except Exception:
                pass
            try:
                await writer.wait_closed()
            except Exception:
                pass

    @staticmethod
    async def _write_response(writer: asyncio.StreamWriter, resp: Response, keep_alive: bool) -> None:
        headers: dict[str, str] = {
            "Content-Length": str(len(resp.body)),
            "Connection": "keep-alive" if keep_alive else "close",
        }
        for key, value in resp.headers.items():
            headers[key] = value
        reason = REASONS.get(resp.status, "OK")
        head = [f"HTTP/1.1 {resp.status} {reason}".encode("latin-1")]
        for key, value in headers.items():
            head.append(f"{key}: {value}".encode("latin-1"))
        head.append(b"")
        head.append(b"")
        writer.write(b"\r\n".join(head) + resp.body)
        await writer.drain()


@dataclass
class ClientResponse:
    status: int
    headers: dict[str, str]
    body: bytes

    def json(self):
        import json

        return json.loads(self.body.decode("utf-8"))


class _PoolConn:
    __slots__ = ("key", "reader", "writer", "lock", "closed", "last_used")

    def __init__(self, key, reader, writer):
        self.key = key
        self.reader = reader
        self.writer = writer
        self.lock = asyncio.Lock()
        self.closed = False
        self.last_used = 0.0


class PooledHttpClient:
    """Keep-alive connection pool keyed by ``(host, port)``."""

    def __init__(self, max_per_host: int = 128, connect_timeout: float = 5.0):
        self.max_per_host = max_per_host
        self.connect_timeout = connect_timeout
        self._conns: dict[tuple[str, int], list[_PoolConn]] = {}
        self._conds: dict[tuple[str, int], asyncio.Condition] = {}

    def _cond(self, key) -> asyncio.Condition:
        cond = self._conds.get(key)
        if cond is None:
            cond = asyncio.Condition()
            self._conds[key] = cond
        return cond

    async def request(
        self,
        url: str,
        method: str = "GET",
        headers: dict[str, str] | None = None,
        body: bytes = b"",
        read_timeout: float | None = None,
    ) -> ClientResponse:
        parts = urlsplit(url)
        host = parts.hostname or "127.0.0.1"
        port = parts.port or (443 if parts.scheme == "https" else 80)
        key = (host, port)
        target = parts.path or "/"
        if parts.query:
            target += "?" + parts.query

        conn = await self._acquire(key)
        try:
            resp = await self._send(conn, method, target, headers or {}, body, read_timeout)
        except asyncio.CancelledError:
            await self._discard(conn)
            raise
        except Exception:
            await self._discard(conn)
            raise
        # NOTE: release explicitly after the response is fully read; do not
        # use try/else with a return above, because Python skips else when a
        # return leaves the try suite and the connection lock would leak.
        await self._release(conn)
        return resp

    async def _acquire(self, key) -> _PoolConn:
        conns = self._conns.setdefault(key, [])
        cond = self._cond(key)
        async with cond:
            while True:
                for conn in conns:
                    if conn.closed:
                        continue
                    if not conn.lock.locked():
                        await conn.lock.acquire()
                        if not conn.closed:
                            conn.last_used = _loop_time()
                            return conn
                        conn.lock.release()
                if len(conns) < self.max_per_host:
                    conn = await self._connect(key)
                    await conn.lock.acquire()
                    conns.append(conn)
                    return conn
                await cond.wait()

    async def _connect(self, key) -> _PoolConn:
        host, port = key
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port),
                timeout=self.connect_timeout,
            )
        except Exception as exc:
            raise HttpError(f"connect {key} failed: {exc}") from exc
        return _PoolConn(key, reader, writer)

    async def _send(
        self,
        conn: _PoolConn,
        method: str,
        target: str,
        headers: dict[str, str],
        body: bytes,
        read_timeout: float | None,
    ) -> ClientResponse:
        host, port = conn.key
        req_headers = {
            "Host": f"{host}:{port}" if port not in (80, 443) else host,
            "Content-Length": str(len(body)),
            "Connection": "keep-alive",
            "User-Agent": "solo-relay-http/1.0",
            **headers,
        }
        head = [f"{method} {target} HTTP/1.1".encode("latin-1")]
        for key, value in req_headers.items():
            head.append(f"{key}: {value}".encode("latin-1"))
        head.extend([b"", b""])
        conn.writer.write(b"\r\n".join(head) + body)
        await conn.writer.drain()

        async def _read_response() -> ClientResponse:
            status_line = await conn.reader.readuntil(b"\r\n")
            pieces = status_line.split()
            status = int(pieces[1])
            resp_headers: dict[str, str] = {}
            while True:
                line = await conn.reader.readuntil(b"\r\n")
                if line in (b"\r\n", b""):
                    break
                text = line.decode("iso-8859-1").rstrip("\r\n")
                if ":" in text:
                    k, v = text.split(":", 1)
                    resp_headers[k.strip().lower()] = v.strip()
            te = (resp_headers.get("transfer-encoding") or "").lower()
            if "chunked" in te:
                raw = bytearray()
                while True:
                    size_line = await conn.reader.readuntil(b"\r\n")
                    size = int(size_line.split(b";", 1)[0].strip(), 16)
                    if size == 0:
                        await conn.reader.readuntil(b"\r\n")
                        break
                    raw.extend(await conn.reader.readexactly(size))
                    await conn.reader.readexactly(2)
                resp_body = bytes(raw)
            else:
                cl = int(resp_headers.get("content-length", "0"))
                resp_body = await conn.reader.readexactly(cl) if cl else b""
            return ClientResponse(status, resp_headers, resp_body)

        if read_timeout is not None:
            try:
                return await asyncio.wait_for(_read_response(), timeout=read_timeout)
            except asyncio.TimeoutError as exc:
                raise HttpError("read timeout") from exc
        return await _read_response()

    async def _release(self, conn: _PoolConn) -> None:
        conn.last_used = _loop_time()
        try:
            conn.lock.release()
        except RuntimeError:
            pass
        cond = self._conds.get(conn.key)
        if cond is not None:
            # asyncio's Condition.notify requires the condition lock held.
            async with cond:
                cond.notify_all()

    async def _discard(self, conn: _PoolConn) -> None:
        conn.closed = True
        try:
            conn.writer.close()
        except Exception:
            pass
        try:
            await conn.writer.wait_closed()
        except Exception:
            pass
        conns = self._conns.get(conn.key)
        if conns and conn in conns:
            conns.remove(conn)
        try:
            conn.lock.release()
        except RuntimeError:
            pass
        cond = self._conds.get(conn.key)
        if cond is not None:
            async with cond:
                cond.notify_all()

    async def aclose(self) -> None:
        for conns in self._conns.values():
            for conn in list(conns):
                conn.closed = True
                try:
                    conn.writer.close()
                except Exception:
                    pass
        await asyncio.sleep(0)


def _loop_time() -> float:
    try:
        return asyncio.get_running_loop().time()
    except RuntimeError:
        import time

        return time.monotonic()
