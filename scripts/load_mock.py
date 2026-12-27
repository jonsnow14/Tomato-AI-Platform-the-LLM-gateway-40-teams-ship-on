"""Local mock provider for the tool-stream overhead measurement.

One token, no sleep. The response header X-Mock-Handler-Ms is the time this
process spent before the first response byte, in milliseconds. The server is
asyncio so 50 concurrent streams do not queue behind a thread pool.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import time


def handler_time_ms(started: float) -> str:
    """Return milliseconds since started, formatted for the mock header.

    Used by: _handle_connection, just before it writes the status line.
    Changing this: makes client_ttfb - mock_handler_time include or exclude the wrong span.
    The value is milliseconds with three decimal places.
    Test: `uv run pytest tests/test_load.py::test_p95_uses_the_nearest_rank`.
    """
    return f"{(time.perf_counter() - started) * 1000:.3f}"


def _content_length(head: bytes) -> int:
    """Return the Content-Length of one request, or 0 when the header is absent.

    Used by: _handle_connection, after the header block is complete.
    Changing this: reads the body as empty, or waits for a length the client will not send.
    A bad integer is 0. The load-test body is a few hundred bytes.
    Test: `uv run python -m scripts.load_overhead`.
    """
    for line in head.split(b"\r\n"):
        if line.lower().startswith(b"content-length:"):
            raw = line.split(b":", 1)[1].strip()
            try:
                return max(0, int(raw))
            except ValueError:
                return 0
    return 0


def _payload(raw: bytes) -> tuple[bytes, bytes]:
    """Build the mock body and the Content-Type for one chat request.

    Used by: _handle_connection. A stream is one content token, usage, and [DONE].
    Changing this: sleeps, or returns a tool call instead of the token pong.
    Tools in the request do not change the response. A bad JSON body still answers.
    Test: `uv run python -m scripts.load_overhead`.
    """
    try:
        body = json.loads(raw) if raw else {}
    except json.JSONDecodeError:
        body = {}
    if not isinstance(body, dict):
        body = {}
    model = str(body.get("model") or "mock")
    if body.get("stream"):
        payload = (
            f'data: {{"id":"chatcmpl-load","object":"chat.completion.chunk","model":"{model}",'
            '"choices":[{"index":0,"delta":{"content":"pong"}}]}\n\n'
            'data: {"id":"chatcmpl-load","object":"chat.completion.chunk","choices":[],'
            '"usage":{"prompt_tokens":1,"completion_tokens":1,"total_tokens":2}}\n\n'
            "data: [DONE]\n\n"
        ).encode()
        return payload, b"text/event-stream"
    payload = json.dumps(
        {
            "id": "chatcmpl-load",
            "object": "chat.completion",
            "model": model,
            "choices": [
                {"index": 0, "message": {"role": "assistant", "content": "pong"}, "finish_reason": "stop"}
            ],
            "usage": {"prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2},
        }
    ).encode()
    return payload, b"application/json"


def _nodelay(writer: asyncio.StreamWriter) -> None:
    """Turn off Nagle on one accepted socket so a small response is not held for an ACK.

    Used by: _handle_connection, before the first read.
    Changing this: adds about one delayed-ACK wait to every small mock response.
    A socket that is already closed is left alone.
    Test: `uv run python -m scripts.load_overhead`.
    """
    sock = writer.get_extra_info("socket")
    if sock is None:
        return
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        return


async def _handle_connection(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    """Answer keep-alive chat requests on one connection until the client closes it.

    Used by: _serve, once per accepted connection.
    Changing this: sleeps before the status line, or drops the handler-time header.
    The clock starts once the headers are in hand and stops before the first response byte.
    Test: `uv run python -m scripts.load_overhead`.
    """
    _nodelay(writer)
    pending = b""
    try:
        while True:
            while b"\r\n\r\n" not in pending:
                chunk = await reader.read(65536)
                if not chunk:
                    return
                pending += chunk
            head, _, pending = pending.partition(b"\r\n\r\n")
            started = time.perf_counter()
            length = min(_content_length(head), 2_000_000)
            while len(pending) < length:
                chunk = await reader.read(length - len(pending))
                if not chunk:
                    return
                pending += chunk
            raw = pending[:length]
            pending = pending[length:]
            payload, media = _payload(raw)
            await asyncio.sleep(0)
            elapsed = handler_time_ms(started)
            writer.write(
                b"HTTP/1.1 200 OK\r\n"
                b"Content-Type: " + media + b"\r\n"
                b"Content-Length: " + str(len(payload)).encode() + b"\r\n"
                b"X-Mock-Handler-Ms: " + elapsed.encode() + b"\r\n"
                b"Connection: keep-alive\r\n"
                b"\r\n" + payload
            )
            await writer.drain()
    except (asyncio.IncompleteReadError, ConnectionResetError, BrokenPipeError):
        return
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            return


async def _serve(host: str, port: int) -> None:
    """Listen until the process is cancelled. Port 0 asks the kernel for a free port.

    Used by: serve. Compose reaches this process on the Docker network, so the default host
    is every interface inside the container. The host port is not published.
    Changing this: binds only loopback in Compose, so the gateway cannot use http://mock:8091.
    Test: `uv run python -m scripts.load_overhead`.
    """
    server = await asyncio.start_server(_handle_connection, host, port)
    async with server:
        await server.serve_forever()


def serve(port: int) -> None:
    """Run the mock on MOCK_HOST, or 0.0.0.0 when that variable is unset.

    Used by: main. The local measurement sets MOCK_HOST to 127.0.0.1.
    Changing this: exposes the measurement port on the LAN, or hides it from Compose.
    Test: `uv run python -m scripts.load_overhead`.
    """
    host = os.environ.get("MOCK_HOST", "0.0.0.0") or "0.0.0.0"
    asyncio.run(_serve(host, port))


def main() -> None:
    """Serve the mock until the process is stopped. MOCK_PORT defaults to 8091.

    Used by: `python -m scripts.load_mock`, including the Compose loadtest profile.
    Changing this: exits immediately, so the profile has no upstream.
    Test: `uv run python -m scripts.load_mock`.
    """
    port = int(os.environ.get("MOCK_PORT", "8091") or "8091")
    serve(port)


if __name__ == "__main__":
    main()
