"""Minimal pipelined RESP2 async Redis client for hot-path gateway commands.

Batches concurrent commands arriving on the same event-loop tick into a single
socket write on one persistent TCP_NODELAY connection per (loop, url), and parses
full 64 KiB read chunks synchronously without per-line coroutine suspensions.
"""

from __future__ import annotations

import asyncio
import collections
import hashlib
import os
import socket
import ssl
from urllib.parse import unquote, urlsplit


class FastRedisError(Exception):
    """Redis protocol or connection error."""


class _NoScriptError(FastRedisError):
    """Raised when Redis replies NOSCRIPT to EVALSHA."""


_NEED_MORE = object()


def _encode_cmd(*parts: str | bytes | int) -> bytes:
    out = [f"*{len(parts)}\r\n".encode("ascii")]
    for part in parts:
        raw = part if isinstance(part, bytes) else str(part).encode("utf-8")
        out.append(("$" + str(len(raw)) + "\r\n").encode("ascii"))
        out.append(raw)
        out.append(b"\r\n")
    return b"".join(out)


def _parse_one(buf: bytearray, pos: int) -> tuple[object, int]:
    """Parse one complete RESP2 frame from buf[pos:]. Return (_NEED_MORE, pos) if incomplete."""
    n = len(buf)
    if pos >= n:
        return _NEED_MORE, pos
    nl = buf.find(b"\r\n", pos)
    if nl == -1:
        return _NEED_MORE, pos
    prefix = buf[pos]
    body = bytes(buf[pos + 1 : nl])
    next_pos = nl + 2
    if prefix == 43:  # +
        return body.decode("utf-8", errors="replace"), next_pos
    if prefix == 45:  # -
        msg = body.decode("utf-8", errors="replace")
        if msg.startswith("NOSCRIPT"):
            return _NoScriptError(msg), next_pos
        return FastRedisError(msg), next_pos
    if prefix == 58:  # :
        return int(body), next_pos
    if prefix == 36:  # $
        length = int(body)
        if length < 0:
            return None, next_pos
        end = next_pos + length + 2
        if end > n:
            return _NEED_MORE, pos
        return bytes(buf[next_pos : next_pos + length]).decode("utf-8", errors="replace"), end
    if prefix == 42:  # *
        count = int(body)
        if count < 0:
            return None, next_pos
        items: list[object] = []
        cur = next_pos
        for _ in range(count):
            item, cur = _parse_one(buf, cur)
            if item is _NEED_MORE:
                return _NEED_MORE, pos
            items.append(item)
        return items, cur
    raise FastRedisError(f"unexpected RESP prefix: {chr(prefix)!r}")


async def _read_resp_handshake(reader: asyncio.StreamReader) -> object:
    buf = bytearray()
    while True:
        chunk = await reader.read(65536)
        if not chunk:
            raise EOFError("redis closed during handshake")
        buf.extend(chunk)
        val, _ = _parse_one(buf, 0)
        if val is not _NEED_MORE:
            return val


class PipelinedRedis:
    """Single-connection pipelined RESP2 client with automatic per-tick batching."""

    def __init__(self, url: str) -> None:
        self._url = url
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self._reader_task: asyncio.Task[None] | None = None
        self._connect_lock = asyncio.Lock()
        self._pending: collections.deque[tuple[bytes, asyncio.Future[object]]] = collections.deque()
        self._inflight: collections.deque[asyncio.Future[object]] = collections.deque()
        self._flush_scheduled = False
        self._shas: dict[str, str] = {}

    async def _ensure_connected(self) -> None:
        if (
            self._writer is not None
            and not self._writer.is_closing()
            and self._reader_task is not None
            and not self._reader_task.done()
        ):
            return
        async with self._connect_lock:
            if (
                self._writer is not None
                and not self._writer.is_closing()
                and self._reader_task is not None
                and not self._reader_task.done()
            ):
                return
            parts = urlsplit(self._url)
            if parts.scheme not in {"redis", "rediss"}:
                raise FastRedisError("REDIS_URL must use redis:// or rediss://")
            host = parts.hostname or "127.0.0.1"
            port = parts.port or 6379
            ssl_ctx = ssl.create_default_context() if parts.scheme == "rediss" else None
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(host, port, ssl=ssl_ctx, limit=4 * 1024 * 1024),
                timeout=2.0,
            )
            sock = writer.get_extra_info("socket")
            if sock is not None:
                try:
                    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                except OSError:
                    pass

            password = unquote(parts.password) if parts.password is not None else None
            username = unquote(parts.username) if parts.username else None
            db_str = parts.path.lstrip("/")
            db = int(db_str) if db_str.isdigit() else 0
            try:
                if password is not None:
                    if username:
                        writer.write(_encode_cmd("AUTH", username, password))
                    else:
                        writer.write(_encode_cmd("AUTH", password))
                    await writer.drain()
                    res = await asyncio.wait_for(_read_resp_handshake(reader), timeout=2.0)
                    if isinstance(res, Exception):
                        raise res
                if db != 0:
                    writer.write(_encode_cmd("SELECT", str(db)))
                    await writer.drain()
                    res = await asyncio.wait_for(_read_resp_handshake(reader), timeout=2.0)
                    if isinstance(res, Exception):
                        raise res
            except Exception:
                writer.close()
                raise

            self._reader = reader
            self._writer = writer
            self._reader_task = asyncio.get_running_loop().create_task(self._read_loop(reader, writer))

    async def _read_loop(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        buf = bytearray()
        try:
            while True:
                chunk = await reader.read(65536)
                if not chunk:
                    raise EOFError("redis connection closed")
                buf.extend(chunk)
                pos = 0
                while True:
                    val, next_pos = _parse_one(buf, pos)
                    if val is _NEED_MORE:
                        break
                    pos = next_pos
                    if not self._inflight:
                        continue
                    fut = self._inflight.popleft()
                    if not fut.done():
                        if isinstance(val, Exception):
                            fut.set_exception(val)
                        else:
                            fut.set_result(val)
                if pos:
                    del buf[:pos]
        except Exception as exc:
            self._fail_inflight(exc)
        finally:
            if self._writer is writer:
                self._writer = None
                self._reader = None
            try:
                writer.close()
            except Exception:
                pass

    def _fail_inflight(self, exc: Exception) -> None:
        err = exc if isinstance(exc, FastRedisError) else FastRedisError(str(exc))
        while self._inflight:
            fut = self._inflight.popleft()
            if not fut.done():
                fut.set_exception(err)

    def _flush(self) -> None:
        self._flush_scheduled = False
        if not self._pending:
            return
        writer = self._writer
        if writer is None or writer.is_closing():
            err = FastRedisError("redis disconnected before flush")
            while self._pending:
                _, fut = self._pending.popleft()
                if not fut.done():
                    fut.set_exception(err)
            return
        chunks: list[bytes] = []
        while self._pending:
            raw, fut = self._pending.popleft()
            chunks.append(raw)
            self._inflight.append(fut)
        try:
            writer.write(b"".join(chunks))
        except Exception as exc:
            self._fail_inflight(exc)

    async def execute(self, *parts: str | bytes | int) -> object:
        await self._ensure_connected()
        loop = asyncio.get_running_loop()
        fut: asyncio.Future[object] = loop.create_future()
        self._pending.append((_encode_cmd(*parts), fut))
        if not self._flush_scheduled:
            self._flush_scheduled = True
            loop.call_soon(self._flush)
        return await fut

    async def evalsha_or_load(self, source: str, keys: list[str], args: list[str]) -> object:
        sha = self._shas.get(source)
        if sha is None:
            sha = hashlib.sha1(source.encode("utf-8")).hexdigest()
            self._shas[source] = sha
        try:
            return await self.execute("EVALSHA", sha, len(keys), *keys, *args)
        except _NoScriptError:
            loaded = await self.execute("SCRIPT", "LOAD", source)
            if isinstance(loaded, str):
                self._shas[source] = loaded
                sha = loaded
            return await self.execute("EVALSHA", sha, len(keys), *keys, *args)


_clients: dict[tuple[int, str], PipelinedRedis] = {}


def fast_redis() -> PipelinedRedis:
    """Return the per-(loop, url) pipelined RESP2 Redis client."""
    url = os.environ["REDIS_URL"]
    key = (id(asyncio.get_running_loop()), url)
    client = _clients.get(key)
    if client is None:
        client = PipelinedRedis(url)
        _clients[key] = client
    return client
