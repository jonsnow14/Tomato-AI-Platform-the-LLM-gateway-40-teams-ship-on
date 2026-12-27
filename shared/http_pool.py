"""Lightweight O(1) async HTTP/1.1 keep-alive connection pool for upstream providers.

Avoids httpcore's O(N^2) connection assignment and anyio socket-polling overhead
under 50+ concurrent streams while supporting HTTP, HTTPS, Content-Length,
Transfer-Encoding: chunked, and incremental SSE streaming.
"""

from __future__ import annotations

import asyncio
import collections
import gzip
import json
import socket
import ssl
import time
from collections.abc import AsyncIterator
from urllib.parse import urlsplit

_SSL_CONTEXT: ssl.SSLContext | None = None
_MAX_IDLE_PER_ORIGIN = 128
_KEEPALIVE_EXPIRY_S = 30.0
_READ_CHUNK = 65536
_URL_CACHE: dict[str, tuple[tuple[str, str, int], str, str]] = {}


def _parse_url(url: str) -> tuple[tuple[str, str, int], str, str]:
    cached = _URL_CACHE.get(url)
    if cached is not None:
        return cached
    parts = urlsplit(url)
    scheme = parts.scheme.lower()
    if scheme not in {"http", "https"} or not parts.hostname:
        raise HttpPoolError(f"unsupported upstream URL: {url}")
    host = parts.hostname
    default_port = 443 if scheme == "https" else 80
    port = parts.port or default_port
    origin = (scheme, host, port)
    host_header = f"[{host}]" if ":" in host else host
    if port != default_port:
        host_header = f"{host_header}:{port}"
    target = parts.path or "/"
    if parts.query:
        target = f"{target}?{parts.query}"
    res = (origin, host_header, target)
    if len(_URL_CACHE) < 256:
        _URL_CACHE[url] = res
    return res


class HttpPoolError(Exception):
    """Base error for upstream HTTP pool failures."""


class HttpPoolTimeout(HttpPoolError):
    """Raised when connect, request, or response read exceeds its timeout."""


def _ssl_context() -> ssl.SSLContext:
    global _SSL_CONTEXT
    if _SSL_CONTEXT is None:
        _SSL_CONTEXT = ssl.create_default_context()
    return _SSL_CONTEXT


def _set_nodelay(writer: asyncio.StreamWriter) -> None:
    sock = writer.get_extra_info("socket")
    if sock is None:
        return
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass


def _close_writer(writer: asyncio.StreamWriter) -> None:
    try:
        writer.close()
    except Exception:
        pass


class _Headers(dict[str, str]):
    """Case-insensitive response header map with .get() matching httpx.Headers."""

    def get(self, key: str, default: str | None = None) -> str | None:  # type: ignore[override]
        return super().get(key.lower(), default)

    def __contains__(self, key: object) -> bool:
        if isinstance(key, str):
            return super().__contains__(key.lower())
        return False


class PooledResponse:
    """One open HTTP/1.1 upstream response supporting aread(), aiter_lines(), and aclose()."""

    def __init__(
        self,
        pool: HttpPool,
        origin: tuple[str, str, int],
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        status_code: int,
        headers: _Headers,
        keep_alive: bool,
        chunked: bool,
        content_length: int | None,
        timeout_s: float,
    ) -> None:
        self._pool = pool
        self._origin = origin
        self._reader = reader
        self._writer = writer
        self.status_code = status_code
        self.headers = headers
        self._keep_alive = keep_alive
        self._chunked = chunked
        self._content_length = content_length
        self._timeout_s = timeout_s
        self._eof = content_length == 0
        self._closed = False
        self._failed = False

    async def _read_exact(self, n: int) -> bytes:
        try:
            return await asyncio.wait_for(self._reader.readexactly(n), timeout=self._timeout_s)
        except TimeoutError as exc:
            self._failed = True
            raise HttpPoolTimeout("upstream read timed out") from exc
        except (asyncio.IncompleteReadError, OSError) as exc:
            self._failed = True
            raise HttpPoolError(f"upstream read failed: {exc}") from exc

    async def _read_line(self) -> bytes:
        try:
            line = await asyncio.wait_for(self._reader.readline(), timeout=self._timeout_s)
        except TimeoutError as exc:
            self._failed = True
            raise HttpPoolTimeout("upstream read timed out") from exc
        except OSError as exc:
            self._failed = True
            raise HttpPoolError(f"upstream read failed: {exc}") from exc
        if not line:
            self._failed = True
            raise HttpPoolError("upstream closed connection mid-stream")
        return line

    async def _read_some(self, n: int) -> bytes:
        buf = getattr(self._reader, "_buffer", None)
        if buf:
            return await self._reader.read(n)
        try:
            async with asyncio.timeout(self._timeout_s):
                return await self._reader.read(n)
        except TimeoutError as exc:
            self._failed = True
            raise HttpPoolTimeout("upstream read timed out") from exc
        except OSError as exc:
            self._failed = True
            raise HttpPoolError(f"upstream read failed: {exc}") from exc

    async def _iter_bytes(self) -> AsyncIterator[bytes]:
        if self._eof:
            return
        if self._chunked:
            while True:
                size_line = await self._read_line()
                size_text = size_line.split(b";", 1)[0].strip()
                try:
                    size = int(size_text, 16)
                except ValueError as exc:
                    self._failed = True
                    raise HttpPoolError("invalid chunk size") from exc
                if size == 0:
                    while True:
                        trailer = await self._read_line()
                        if trailer in (b"\r\n", b"\n"):
                            break
                    self._eof = True
                    return
                remaining = size
                while remaining > 0:
                    piece = await self._read_some(min(remaining, _READ_CHUNK))
                    if not piece:
                        self._failed = True
                        raise HttpPoolError("upstream closed mid-chunk")
                    remaining -= len(piece)
                    yield piece
                crlf = await self._read_exact(2)
                if crlf != b"\r\n":
                    self._failed = True
                    raise HttpPoolError("malformed chunk terminator")
        elif self._content_length is not None:
            remaining = self._content_length
            while remaining > 0:
                piece = await self._read_some(min(remaining, _READ_CHUNK))
                if not piece:
                    self._failed = True
                    raise HttpPoolError("upstream closed before Content-Length")
                remaining -= len(piece)
                yield piece
            self._eof = True
        else:
            while True:
                piece = await self._read_some(_READ_CHUNK)
                if not piece:
                    self._eof = True
                    return
                yield piece

    async def aread(self) -> bytes:
        chunks: list[bytes] = []
        async for piece in self._iter_bytes():
            chunks.append(piece)
        raw = b"".join(chunks)
        if self.headers.get("content-encoding") == "gzip" and raw:
            raw = gzip.decompress(raw)
        return raw

    async def aiter_lines(self) -> AsyncIterator[str]:
        buf = bytearray()
        async for piece in self._iter_bytes():
            buf.extend(piece)
            while True:
                idx = buf.find(b"\n")
                if idx == -1:
                    break
                raw_line = bytes(buf[:idx])
                del buf[: idx + 1]
                if raw_line.endswith(b"\r"):
                    raw_line = raw_line[:-1]
                yield raw_line.decode("utf-8", errors="replace")
        if buf:
            raw_line = bytes(buf)
            if raw_line.endswith(b"\r"):
                raw_line = raw_line[:-1]
            yield raw_line.decode("utf-8", errors="replace")

    async def aclose(self) -> None:
        if self._closed:
            return
        self._closed = True
        if (
            self._eof
            and self._keep_alive
            and not self._failed
            and not self._writer.is_closing()
            and not self._reader.at_eof()
        ):
            self._pool._release(self._origin, self._reader, self._writer)
        else:
            _close_writer(self._writer)


class HttpPool:
    """Per-event-loop O(1) HTTP/1.1 keep-alive connection pool."""

    def __init__(self) -> None:
        self._idle: dict[tuple[str, str, int], collections.deque[tuple[asyncio.StreamReader, asyncio.StreamWriter, float]]] = {}

    def _acquire_idle(self, origin: tuple[str, str, int]) -> tuple[asyncio.StreamReader, asyncio.StreamWriter] | None:
        bucket = self._idle.get(origin)
        if not bucket:
            return None
        now = time.monotonic()
        while bucket:
            reader, writer, expiry = bucket.pop()
            if now < expiry and not writer.is_closing() and not reader.at_eof():
                return reader, writer
            _close_writer(writer)
        return None

    def _release(
        self,
        origin: tuple[str, str, int],
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
    ) -> None:
        bucket = self._idle.get(origin)
        if bucket is None:
            bucket = collections.deque()
            self._idle[origin] = bucket
        if len(bucket) >= _MAX_IDLE_PER_ORIGIN:
            _close_writer(writer)
            return
        bucket.append((reader, writer, time.monotonic() + _KEEPALIVE_EXPIRY_S))

    async def _open(
        self,
        origin: tuple[str, str, int],
        connect_timeout: float,
    ) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
        scheme, host, port = origin
        ssl_ctx = _ssl_context() if scheme == "https" else None
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port, ssl=ssl_ctx, limit=1024 * 1024),
                timeout=connect_timeout,
            )
        except TimeoutError as exc:
            raise HttpPoolTimeout("upstream connect timed out") from exc
        except OSError as exc:
            raise HttpPoolError(f"upstream connect failed: {exc}") from exc
        _set_nodelay(writer)
        return reader, writer

    async def post_json(
        self,
        url: str,
        headers: dict[str, str],
        payload: dict[str, object],
        timeout_s: float,
    ) -> PooledResponse:
        origin, host_header, target = _parse_url(url)

        body = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        lines = [
            f"POST {target} HTTP/1.1",
            f"Host: {host_header}",
            "Connection: keep-alive",
            "Accept-Encoding: identity",
            f"Content-Length: {len(body)}",
        ]
        for key, value in headers.items():
            lower = key.lower()
            if lower in {"host", "content-length", "connection", "accept-encoding"}:
                continue
            lines.append(f"{key}: {value}")
        raw_req = ("\r\n".join(lines) + "\r\n\r\n").encode("latin-1") + body

        budget = max(0.05, timeout_s)
        connect_timeout = min(5.0, budget)
        deadline = time.monotonic() + budget

        for attempt in range(2):
            reused = False
            pair = self._acquire_idle(origin) if attempt == 0 else None
            if pair is not None:
                reader, writer = pair
                reused = True
            else:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise HttpPoolTimeout("upstream connect timed out")
                reader, writer = await self._open(origin, min(connect_timeout, remaining))

            try:
                writer.write(raw_req)
                if writer.transport.get_write_buffer_size() > 65536:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise TimeoutError()
                    await asyncio.wait_for(writer.drain(), timeout=remaining)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise TimeoutError()
                async with asyncio.timeout(remaining):
                    head_block = await reader.readuntil(b"\r\n\r\n")
            except TimeoutError as exc:
                _close_writer(writer)
                raise HttpPoolTimeout("upstream timed out waiting for response") from exc
            except (asyncio.IncompleteReadError, EOFError, OSError) as exc:
                _close_writer(writer)
                if reused and attempt == 0:
                    continue
                raise HttpPoolError(f"upstream request failed: {exc}") from exc

            try:
                header_lines = head_block[:-4].decode("latin-1").split("\r\n")
                status_parts = header_lines[0].strip().split(" ", 2)
                if len(status_parts) < 2 or not status_parts[0].startswith("HTTP/"):
                    raise HttpPoolError("invalid HTTP status line")
                proto = status_parts[0].upper()
                status_code = int(status_parts[1])
                resp_headers = _Headers()
                for hline in header_lines[1:]:
                    colon = hline.find(":")
                    if colon > 0:
                        lk = hline[:colon].strip().lower()
                        val = hline[colon + 1 :].strip()
                        if lk in resp_headers:
                            resp_headers[lk] = f"{resp_headers[lk]}, {val}"
                        else:
                            resp_headers[lk] = val
            except HttpPoolError:
                _close_writer(writer)
                raise
            except Exception as exc:
                _close_writer(writer)
                raise HttpPoolError(f"upstream header parse failed: {exc}") from exc

            te = (resp_headers.get("transfer-encoding") or "").lower()
            chunked = "chunked" in te
            content_length: int | None = None
            if not chunked:
                if status_code in (204, 304):
                    content_length = 0
                elif "content-length" in resp_headers:
                    try:
                        content_length = max(0, int(resp_headers["content-length"].split(",")[0].strip()))
                    except ValueError:
                        content_length = None

            conn_hdr = (resp_headers.get("connection") or "").lower()
            if "close" in conn_hdr:
                keep_alive = False
            elif proto == "HTTP/1.0":
                keep_alive = "keep-alive" in conn_hdr
            else:
                keep_alive = True
            if not chunked and content_length is None:
                keep_alive = False

            return PooledResponse(
                pool=self,
                origin=origin,
                reader=reader,
                writer=writer,
                status_code=status_code,
                headers=resp_headers,
                keep_alive=keep_alive,
                chunked=chunked,
                content_length=content_length,
                timeout_s=budget,
            )

        raise HttpPoolError("upstream request failed")


_pools: dict[int, HttpPool] = {}


def upstream_pool() -> HttpPool:
    """Return the shared HTTP/1.1 keep-alive pool for the current event loop."""
    loop_id = id(asyncio.get_running_loop())
    pool = _pools.get(loop_id)
    if pool is None:
        pool = HttpPool()
        _pools[loop_id] = pool
    return pool
