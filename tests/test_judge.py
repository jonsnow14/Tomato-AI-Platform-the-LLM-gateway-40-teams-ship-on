"""Phase 9 judge checks. Every assertion calls PUBLIC_ORIGIN over HTTP.

The fixture starts one local origin when PUBLIC_ORIGIN is unset or loopback.
That origin routes like Caddy: /healthz and /v1 to the gateway, and /api/eval,
/api/prompts, /admin, and /dashboard to control. A non-loopback PUBLIC_ORIGIN
is called as given and no local stack is started.
"""

from __future__ import annotations

import asyncio
import json
import os
import socket
import threading
import time
import uuid
from collections.abc import Iterator
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, urlunparse

import httpx
import psycopg
import pytest
import uvicorn
from psycopg import sql
from redis.asyncio import Redis

from control.app import app as control_app
from eval_runner.runner import claim_run, finish
from gateway.app import app as gateway_app
from shared.breaker import breaker_key
from shared.budgets import reserve_cost
from shared.migrate import apply_migrations
from shared.providers import load_providers
from shared.routing import usd_inr
from worker.consumer import consume_available

PROVIDERS = ("xai", "groq", "sarvam", "openai")
USAGE = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}
SCHEMA = {
    "type": "json_schema",
    "json_schema": {
        "name": "decision",
        "schema": {
            "type": "object",
            "properties": {"decision": {"type": "string"}},
            "required": ["decision"],
            "additionalProperties": False,
        },
    },
}
_ENV_KEYS = (
    "DATABASE_URL",
    "TOMATO_EVAL_HOOKS",
    "USD_INR",
    "PROVIDER_TIMEOUT_S",
    "CACHE_EMBED",
    "TRACE_STREAM",
    "TRACE_CONSUMER",
    "GATEWAY_URL",
    "PUBLIC_ORIGIN",
    "XAI_API_KEY",
    "GROQ_API_KEY",
    "SARVAM_API_KEY",
    "OPENAI_API_KEY",
    "XAI_BASE_URL",
    "GROQ_BASE_URL",
    "SARVAM_BASE_URL",
    "OPENAI_BASE_URL",
)


class _Handler(BaseHTTPRequestHandler):
    """OpenAI-shaped mock. Schema sentinels choose the assistant text. Other calls return pong.

    Used by: the origin fixture. The four vendor base URLs point at this server.
    Changing this: hides a schema repair or a stream usage chunk from the origin checks.
    A hang is not scripted here. The hold check points one provider at a silent socket.
    Test: `uv run pytest tests/test_judge.py`.
    """

    def do_POST(self) -> None:
        """Answer one provider POST with SSE, a tool call, or a text completion.

        Used by: BaseHTTPRequestHandler when the mock accepts a POST.
        Changing this: returns the broken schema JSON to the client, or drops the usage object
        the stream check compares with the dashboard.
        Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json tests/test_judge.py::test_stream_and_tools`.
        """
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        body = json.loads(raw)
        if body.get("stream"):
            payload = _sse(body)
            content_type = "text/event-stream"
        elif body.get("tools"):
            payload = json.dumps(_tool_response(body)).encode()
            content_type = "application/json"
        else:
            payload = json.dumps(_text_response(body)).encode()
            content_type = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        """Swallow the stdlib request log.

        Used by: BaseHTTPRequestHandler on each mock request.
        Changing this: fills pytest output. It does not change the response.
        Test: `uv run pytest tests/test_judge.py`.
        """
        return


def _joined(body: dict[str, object]) -> str:
    """Join message content strings so the mock can see the repair note.

    Used by: _answer. Tool-call argument strings are not included.
    Changing this: misses the repair note, so the mock keeps returning broken JSON.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json`.
    """
    parts: list[str] = []
    messages = body.get("messages")
    if not isinstance(messages, list):
        return ""
    for message in messages:
        if not isinstance(message, dict):
            continue
        content = message.get("content")
        if isinstance(content, str):
            parts.append(content)
    return "\n".join(parts)


def _answer(body: dict[str, object]) -> str:
    """Pick the assistant text. STILL_BAD stays invalid. A repair note returns valid JSON.

    Used by: _text_response. SCHEMA_BAD without the repair note returns the broken text.
    Changing this: makes the repair check pass without a second provider call.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json tests/test_judge.py::test_a_failed_schema_repair_adds_an_error`.
    """
    text = _joined(body)
    if "STILL_BAD" in text:
        return "not-json"
    if "did not match" in text:
        return '{"decision":"ok"}'
    if "SCHEMA_BAD" in text:
        return "not-json"
    return "pong"


def _text_response(body: dict[str, object]) -> dict[str, object]:
    """Build a non-stream completion. The model field echoes the outbound model id.

    Used by: _Handler.do_POST when the body is not a stream and has no tools.
    Changing this: hides the outbound model id from the chaos check, or drops usage.
    Test: `uv run pytest tests/test_judge.py::test_chaos_for_each_provider_and_a_pinned_model`.
    """
    return {
        "id": "chatcmpl-judge",
        "object": "chat.completion",
        "model": body.get("model"),
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": _answer(body)},
                "finish_reason": "stop",
            }
        ],
        "usage": USAGE,
    }


def _tool_response(body: dict[str, object]) -> dict[str, object]:
    """Build a non-stream tool call named get_weather.

    Used by: _Handler.do_POST when the body has tools and is not a stream.
    Changing this: drops the tool call the stream-and-tools check reads.
    Test: `uv run pytest tests/test_judge.py::test_stream_and_tools`.
    """
    return {
        "id": "chatcmpl-tool",
        "object": "chat.completion",
        "model": body.get("model"),
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "get_weather", "arguments": "{\"city\":\"Mumbai\"}"},
                        }
                    ],
                },
                "finish_reason": "tool_calls",
            }
        ],
        "usage": USAGE,
    }


def _sse(body: dict[str, object]) -> bytes:
    """Build a short SSE body whose last chunk carries USAGE and then data: [DONE].

    Used by: _Handler.do_POST when the outbound body sets stream.
    Changing this: removes the usage chunk the stream check compares with the dashboard.
    Test: `uv run pytest tests/test_judge.py::test_stream_and_tools tests/test_judge.py::test_streaming_usage_matches_the_provider`.
    """
    request_id = "chatcmpl-stream"
    model = body.get("model")
    delta = {
        "id": request_id,
        "model": model,
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": "pong"}}],
    }
    final = {
        "id": request_id,
        "model": model,
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
        "usage": USAGE,
    }
    return (
        f"data: {json.dumps(delta)}\n\n".encode()
        + f"data: {json.dumps(final)}\n\n".encode()
        + b"data: [DONE]\n\n"
    )


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the origin fixture when it creates and drops the throwaway database.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_judge.py`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


def _loopback(url: str) -> bool:
    """Return whether a URL host is empty or a loopback name.

    Used by: the origin fixture. A non-loopback PUBLIC_ORIGIN is used as given.
    Changing this: starts a local stack when the judge should call the public VM,
    or ignores a local origin and calls a host that is not up.
    Test: `uv run pytest tests/test_judge.py`.
    """
    host = (urlparse(url).hostname or "").lower()
    return host in {"", "localhost", "127.0.0.1", "::1"}


def _routing_keys() -> list[str]:
    """List quality:rank and the breaker and latency keys this file may delete.

    Used by: _clear_routing. quality:rank is deleted so a finished eval cannot change
    the next test's provider order.
    Changing this: leaves a rank in Redis. Equal scores sort by name, so groq can pass xAI.
    Test: `uv run pytest tests/test_judge.py`.
    """
    keys = ["quality:rank"]
    for name in PROVIDERS:
        keys.extend(
            [
                breaker_key(name),
                f"breaker:{name}:events",
                f"breaker:{name}:probe",
                f"latency:{name}",
            ]
        )
    return keys


def _clear_routing() -> None:
    """Delete routing keys this file owns. Do not flush Redis.

    Used by: the autouse fixture, before each test and again after it.
    Changing this: lets an open breaker skip xAI, or leaves quality:rank set for the next file.
    Test: `uv run pytest tests/test_judge.py`.
    """

    async def clear() -> None:
        """Delete the routing keys and close the client.

        Used by: _clear_routing.
        Changing this: leaves a key that the next test will read.
        Test: `uv run pytest tests/test_judge.py`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            await client.delete(*_routing_keys())
        finally:
            await client.aclose()

    asyncio.run(clear())


def _redis_get(key: str) -> str | None:
    """Return one Redis string, or None when the key is missing.

    Used by: the origin fixture, to save eval:runner:api_key before this file overwrites it.
    Changing this: loses the previous runner key. Later prompt tests would mint a new one,
    but the previous plaintext would stay replaced until they do.
    Test: `uv run pytest tests/test_judge.py::test_eval_comparison_uses_the_eval_team`.
    """

    async def read() -> str | None:
        """Read the key and close the client.

        Used by: _redis_get.
        Changing this: returns a stale value or leaks the client.
        Test: `uv run pytest tests/test_judge.py::test_eval_comparison_uses_the_eval_team`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            value = await client.get(key)
        finally:
            await client.aclose()
        return value if isinstance(value, str) else None

    return asyncio.run(read())


def _redis_restore(key: str, value: str | None) -> None:
    """Put a Redis string back, or delete the key when the saved value was missing.

    Used by: the origin fixture teardown for eval:runner:api_key and the private trace stream.
    Changing this: leaves a runner key whose team lived in the dropped database.
    Test: `uv run pytest tests/test_judge.py::test_eval_comparison_uses_the_eval_team`.
    """

    async def write() -> None:
        """Write or delete the key and close the client.

        Used by: _redis_restore.
        Changing this: keeps the judge's runner plaintext in Redis after the database is gone.
        Test: `uv run pytest tests/test_judge.py::test_eval_comparison_uses_the_eval_team`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            if value is None:
                await client.delete(key)
            else:
                await client.set(key, value)
        finally:
            await client.aclose()

    asyncio.run(write())


async def origin_app(scope: dict[str, object], receive: object, send: object) -> None:
    """Route one local origin the way Caddy does, including the prompt registry.

    Used by: the origin fixture's uvicorn server. Tests call this process by HTTP.
    Changing this: splits chat from POST /api/eval/team onto different hosts, or hides
    /api/prompts so a promote cannot be seen from the same origin.
    Test: `uv run pytest tests/test_judge.py::test_chat_and_eval_team_share_one_origin`.
    """
    if scope.get("type") == "lifespan":
        while True:
            message = await receive()  # type: ignore[operator]
            kind = message.get("type") if isinstance(message, dict) else ""
            if kind == "lifespan.startup":
                await send({"type": "lifespan.startup.complete"})  # type: ignore[operator]
            elif kind == "lifespan.shutdown":
                await send({"type": "lifespan.shutdown.complete"})  # type: ignore[operator]
                return
        return
    path = str(scope.get("path") or "/")
    if path == "/healthz" or path.startswith("/v1/"):
        await gateway_app(scope, receive, send)
        return
    control = (
        path == "/dashboard"
        or path.startswith("/dashboard/")
        or path == "/admin"
        or path.startswith("/admin/")
        or path.startswith("/api/eval/")
        or path == "/api/prompts"
        or path.startswith("/api/prompts/")
    )
    if control:
        await control_app(scope, receive, send)
        return
    await send(  # type: ignore[operator]
        {
            "type": "http.response.start",
            "status": 404,
            "headers": [(b"content-type", b"text/plain")],
        }
    )
    await send({"type": "http.response.body", "body": b"not found"})  # type: ignore[operator]


def _dashboard(origin: str) -> dict[str, object]:
    """Load the dashboard JSON embedded in GET /dashboard on the origin.

    Used by: the judge checks that read a trace through the public origin.
    Changing this: reads Postgres from the test process, or ignores the messages field.
    Test: `uv run pytest tests/test_judge.py::test_pii_is_absent_from_the_recorded_body`.
    """
    response = httpx.get(origin + "/dashboard", timeout=30)
    assert response.status_code == 200, response.text
    marker = 'id="dashboard-data">'
    start = response.text.index(marker) + len(marker)
    end = response.text.index("</script>", start)
    loaded = json.loads(response.text[start:end])
    assert isinstance(loaded, dict)
    return loaded


def _rows_with(data: dict[str, object], marker: str) -> list[dict[str, object]]:
    """Return recent dashboard rows whose stored messages contain marker.

    Used by: _wait_rows. The match is on the JSON text of the messages field.
    Changing this: misses a redacted row, or matches a row from another request.
    Test: `uv run pytest tests/test_judge.py::test_pii_is_absent_from_the_recorded_body`.
    """
    recent = data.get("recent")
    if not isinstance(recent, list):
        return []
    found: list[dict[str, object]] = []
    for row in recent:
        if not isinstance(row, dict):
            continue
        blob = json.dumps(row.get("messages"), default=str)
        if marker in blob:
            found.append(row)
    return found


def _wait_rows(origin: str, marker: str, count: int, timeout: float = 8) -> list[dict[str, object]]:
    """Poll the dashboard until at least count rows contain marker.

    Used by: the judge checks that need a trace after the worker inserts it.
    Changing this: reads the dashboard once and races the worker. Recent rows are newest first.
    Test: `uv run pytest tests/test_judge.py::test_trace_row_is_on_the_dashboard`.
    """
    deadline = time.monotonic() + timeout
    last: dict[str, object] = {}
    while time.monotonic() < deadline:
        last = _dashboard(origin)
        rows = _rows_with(last, marker)
        if len(rows) >= count:
            return rows
        time.sleep(0.05)
    raise AssertionError(f"missing {marker}")


def _team(origin: str, payload: dict[str, object] | None = None) -> str:
    """Create a team on the origin and return the plaintext key.

    Used by: the judge checks. The key is not logged.
    Changing this: builds a team in process and skips POST /api/eval/team on the origin.
    Test: `uv run pytest tests/test_judge.py::test_chat_and_eval_team_share_one_origin`.
    """
    response = httpx.post(origin + "/api/eval/team", json=payload or {}, timeout=30)
    assert response.status_code == 200, response.text
    body = response.json()
    assert set(body) == {"api_key"}
    key = str(body["api_key"])
    assert key.startswith("tomato_")
    return key


def _post(
    origin: str,
    key: str,
    body: dict[str, object],
    extra: dict[str, str] | None = None,
    timeout: float = 30,
) -> httpx.Response:
    """POST one chat completion to the origin.

    Used by: the judge checks. The bearer token is the team key.
    Changing this: calls the gateway app in process, so the check no longer uses PUBLIC_ORIGIN.
    Test: `uv run pytest tests/test_judge.py`.
    """
    headers = {"Authorization": f"Bearer {key}"}
    if extra:
        headers.update(extra)
    return httpx.post(origin + "/v1/chat/completions", json=body, headers=headers, timeout=timeout)


def _content_from_sse(raw: str) -> str:
    """Return the assistant text joined from SSE delta content fields.

    Used by: the streamed schema check. JSON inside a delta is escaped in the wire text.
    Changing this: looks for the raw substring and misses a repaired JSON string.
    Test: `uv run pytest tests/test_judge.py::test_stream_schema_repair_emits_one_clean_sequence`.
    """
    parts: list[str] = []
    for line in raw.splitlines():
        if not line.startswith("data:"):
            continue
        piece = line[5:].strip()
        if not piece or piece == "[DONE]":
            continue
        try:
            chunk = json.loads(piece)
        except json.JSONDecodeError:
            continue
        choices = chunk.get("choices") if isinstance(chunk, dict) else None
        if not isinstance(choices, list):
            continue
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            delta = choice.get("delta")
            if isinstance(delta, dict) and isinstance(delta.get("content"), str):
                parts.append(delta["content"])
    return "".join(parts)


def _usage_from_sse(raw: str) -> dict[str, object] | None:
    """Return the last usage object in an SSE body.

    Used by: the streaming usage check.
    Changing this: reads a usage object the client did not receive.
    Test: `uv run pytest tests/test_judge.py::test_streaming_usage_matches_the_provider`.
    """
    found: dict[str, object] | None = None
    for line in raw.splitlines():
        if not line.startswith("data:"):
            continue
        piece = line[5:].strip()
        if not piece or piece == "[DONE]":
            continue
        try:
            chunk = json.loads(piece)
        except json.JSONDecodeError:
            continue
        if isinstance(chunk, dict) and isinstance(chunk.get("usage"), dict):
            found = chunk["usage"]
    return found


@pytest.fixture(scope="module")
def origin() -> Iterator[str]:
    """Yield PUBLIC_ORIGIN. Start a local origin when that variable is unset or loopback.

    Used by: every test in this module.
    Changing this: points the checks at TestClient, or leaves a throwaway database behind.
    A non-loopback PUBLIC_ORIGIN is not replaced. Vendor keys for the local stack stay in
    the process environment and are restored afterwards.
    Test: `uv run pytest tests/test_judge.py`.
    """
    configured = os.environ.get("PUBLIC_ORIGIN", "").strip()
    if configured and not _loopback(configured):
        yield configured.rstrip("/")
        return
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    saved = {key: os.environ.get(key) for key in _ENV_KEYS}
    runner_key = _redis_get("eval:runner:api_key")
    name = "tomato_p9_" + uuid.uuid4().hex[:12]
    admin = _with_database(base, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    database_url = _with_database(base, name)
    apply_migrations(database_url)
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    mock_thread = threading.Thread(target=server.serve_forever, daemon=True)
    mock_thread.start()
    mock = f"http://127.0.0.1:{server.server_address[1]}/v1"
    stream = "traces-judge-" + uuid.uuid4().hex
    os.environ["DATABASE_URL"] = database_url
    os.environ["TOMATO_EVAL_HOOKS"] = "1"
    os.environ["USD_INR"] = "84"
    os.environ["PROVIDER_TIMEOUT_S"] = "60"
    os.environ["CACHE_EMBED"] = "hash"
    os.environ["TRACE_STREAM"] = stream
    os.environ["TRACE_CONSUMER"] = "judge-" + uuid.uuid4().hex[:8]
    for provider in PROVIDERS:
        upper = provider.upper()
        os.environ[f"{upper}_API_KEY"] = f"vendor-{provider}"
        os.environ[f"{upper}_BASE_URL"] = mock
    config = uvicorn.Config(origin_app, host="127.0.0.1", port=0, log_level="warning", access_log=False)
    http_server = uvicorn.Server(config)
    stop = threading.Event()

    def serve() -> None:
        """Run uvicorn until the fixture sets should_exit.

        Used by: the origin fixture thread.
        Changing this: leaves the port closed, so the judge tests cannot connect.
        Test: `uv run pytest tests/test_judge.py`.
        """
        http_server.run()

    def drain() -> None:
        """Insert traces until the fixture stops the worker.

        Used by: the origin fixture thread.
        Changing this: leaves dashboard rows missing after a completion.
        Test: `uv run pytest tests/test_judge.py::test_trace_row_is_on_the_dashboard`.
        """
        while not stop.is_set():
            try:
                asyncio.run(consume_available(200))
            except Exception:
                stop.wait(0.05)

    def score() -> None:
        """Score pending eval runs until the fixture stops the runner.

        Used by: the origin fixture thread. The runner calls GATEWAY_URL, which is this origin.
        Changing this: leaves a queued comparison pending, or scores it in process and skips the origin.
        Test: `uv run pytest tests/test_judge.py::test_eval_comparison_uses_the_eval_team`.
        """
        while not stop.is_set():
            try:
                claimed = claim_run(None)
            except Exception:
                claimed = None
            if claimed is None:
                stop.wait(0.2)
                continue
            try:
                asyncio.run(finish(claimed))
            except Exception:
                stop.wait(0.2)

    http_thread = threading.Thread(target=serve, daemon=True)
    http_thread.start()
    deadline = time.monotonic() + 5
    while not http_server.started and time.monotonic() < deadline:
        time.sleep(0.05)
    if not http_server.started:
        stop.set()
        http_server.should_exit = True
        raise RuntimeError("local origin did not start")
    sockets = http_server.servers[0].sockets
    assert sockets is not None
    port = sockets[0].getsockname()[1]
    local = f"http://127.0.0.1:{port}"
    os.environ["PUBLIC_ORIGIN"] = local
    os.environ["GATEWAY_URL"] = local
    worker = threading.Thread(target=drain, daemon=True)
    runner = threading.Thread(target=score, daemon=True)
    worker.start()
    runner.start()
    _clear_routing()
    try:
        yield local
    finally:
        stop.set()
        runner.join(timeout=10)
        worker.join(timeout=5)
        http_server.should_exit = True
        http_thread.join(timeout=5)
        server.shutdown()
        mock_thread.join(timeout=2)
        _clear_routing()
        _redis_restore("eval:runner:api_key", runner_key)
        _redis_restore(stream, None)
        for key, value in saved.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture(autouse=True)
def _routing(origin: str) -> Iterator[None]:
    """Clear quality ranks and breaker keys around each judge test.

    Used by: pytest, before and after every test in this module.
    Changing this: lets an eval rank or a hung provider change the next test's provider.
    Test: `uv run pytest tests/test_judge.py`.
    """
    del origin
    _clear_routing()
    yield
    _clear_routing()


def test_chat_and_eval_team_share_one_origin(origin: str) -> None:
    """Assert chat and team create answer on the same host and port.

    Used by: pytest. Production code does not call it.
    Changing this: lets the two routes live on different origins. Both calls use PUBLIC_ORIGIN.
    Test: `uv run pytest tests/test_judge.py::test_chat_and_eval_team_share_one_origin`.
    """
    team = httpx.post(origin + "/api/eval/team", json={}, timeout=30)
    assert team.status_code == 200, team.text
    key = str(team.json()["api_key"])
    chat = _post(origin, key, {"model": "auto", "messages": [{"role": "user", "content": "origin-ping"}]})
    assert chat.status_code == 200, chat.text
    assert team.url.host == chat.url.host
    assert team.url.port == chat.url.port


def test_stream_and_tools(origin: str) -> None:
    """Assert a stream ends with [DONE] and a tool call is forwarded.

    Used by: pytest. Production code does not call it.
    Changing this: buffers an ordinary stream, or drops the tool call on the way back.
    Test: `uv run pytest tests/test_judge.py::test_stream_and_tools`.
    """
    key = _team(origin)
    stream = _post(
        origin,
        key,
        {"model": "grok-4.7", "stream": True, "messages": [{"role": "user", "content": "stream-ping"}]},
    )
    assert stream.status_code == 200, stream.text
    assert "data: [DONE]" in stream.text
    tools = _post(
        origin,
        key,
        {
            "model": "gpt-6-luna",
            "messages": [{"role": "user", "content": "tool-ping"}],
            "tools": [{"type": "function", "function": {"name": "get_weather"}}],
        },
    )
    assert tools.status_code == 200, tools.text
    body = tools.json()
    message = body["choices"][0]["message"]
    assert message["tool_calls"][0]["function"]["name"] == "get_weather"


def test_unknown_model_and_auto(origin: str) -> None:
    """Assert an unknown model and auto both answer with the best_quality default.

    Used by: pytest. Production code does not call it.
    Changing this: sends the unknown id to a vendor, or picks a provider other than the cold-start
    best_quality default. Ranks are cleared before the test.
    Test: `uv run pytest tests/test_judge.py::test_unknown_model_and_auto`.
    """
    key = _team(origin)
    for model in ("not-a-real-model", "auto"):
        response = _post(
            origin,
            key,
            {"model": model, "messages": [{"role": "user", "content": f"route-{model}"}]},
        )
        assert response.status_code == 200, response.text
        assert response.json()["model"] == "grok-4.7"


def test_chaos_for_each_provider_and_a_pinned_model(origin: str) -> None:
    """Assert chaos still returns 200, and a pinned failed provider is answered by another catalog.

    Used by: pytest. Production code does not call it.
    Changing this: lets fail-provider take the named vendor down for the next call, or returns
    the pinned model id from a provider that does not list it.
    Test: `uv run pytest tests/test_judge.py::test_chaos_for_each_provider_and_a_pinned_model`.
    """
    key = _team(origin)
    for name in PROVIDERS:
        response = _post(
            origin,
            key,
            {"model": "auto", "messages": [{"role": "user", "content": f"chaos-{name}"}]},
            {"X-Tomato-Chaos": f"fail-provider={name}"},
        )
        assert response.status_code == 200, response.text
    pinned = _post(
        origin,
        key,
        {"model": "grok-4.7", "messages": [{"role": "user", "content": "chaos-pinned-grok"}]},
        {"X-Tomato-Chaos": "fail-provider=xai"},
    )
    assert pinned.status_code == 200, pinned.text
    catalogs = {provider.name: set(provider.model_ids()) for provider in load_providers()}
    rows = _wait_rows(origin, "chaos-pinned-grok", 1)
    row = rows[0]
    answered = str(row["provider"])
    outbound = str(row["outbound_model"])
    assert answered != "xai"
    assert outbound in catalogs[answered]
    assert pinned.json()["model"] == outbound


def test_rpm_and_budget_return_429(origin: str) -> None:
    """Assert a tiny rpm and a zero budget return the matching 429 bodies.

    Used by: pytest. Production code does not call it.
    Changing this: lets either cap call through, or swaps the error type.
    Test: `uv run pytest tests/test_judge.py::test_rpm_and_budget_return_429`.
    """
    limited = _team(origin, {"rpm": 1, "budget_inr": "1000"})
    first = _post(origin, limited, {"model": "auto", "messages": [{"role": "user", "content": "rpm-one"}]})
    assert first.status_code == 200, first.text
    second = _post(origin, limited, {"model": "auto", "messages": [{"role": "user", "content": "rpm-two"}]})
    assert second.status_code == 429
    assert second.json()["error"]["type"] == "rate_limit_exceeded"
    assert second.json()["error"]["code"] == "rate_limit_exceeded"
    assert second.headers["retry-after"] == "60"
    broke = _team(origin, {"rpm": 10, "budget_inr": "0"})
    denied = _post(origin, broke, {"model": "auto", "messages": [{"role": "user", "content": "budget-zero"}]})
    assert denied.status_code == 429
    assert denied.json()["error"] == {
        "message": "Team budget exceeded",
        "type": "budget_exceeded",
        "code": "budget_exceeded",
    }


def test_streaming_usage_matches_the_provider(origin: str) -> None:
    """Assert the SSE usage chunk equals the token totals on the dashboard.

    Used by: pytest. Production code does not call it.
    Changing this: stores an estimate when the provider sent usage, or drops the usage chunk.
    Test: `uv run pytest tests/test_judge.py::test_streaming_usage_matches_the_provider`.
    """
    key = _team(origin)
    marker = "usage-stream"
    response = _post(
        origin,
        key,
        {"model": "grok-4.7", "stream": True, "messages": [{"role": "user", "content": marker}]},
    )
    assert response.status_code == 200, response.text
    usage = _usage_from_sse(response.text)
    assert usage is not None
    rows = _wait_rows(origin, marker, 1)
    assert rows[0]["prompt_tokens"] == usage["prompt_tokens"]
    assert rows[0]["completion_tokens"] == usage["completion_tokens"]
    assert rows[0]["usage_source"] == "provider"


def test_an_expired_hold_no_longer_blocks(origin: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Assert a dead request leaves a hold, the next call is 429, and the call after expiry is 200.

    Used by: pytest. Production code does not call it. The HTTP calls go to PUBLIC_ORIGIN.
    The clock moves inside this process so the check does not wait out the 30 second grace.
    Changing this: releases the hold on a timeout, or keeps blocking after the grace.
    Test: `uv run pytest tests/test_judge.py::test_an_expired_hold_no_longer_blocks`.
    """
    clock = {"now": 1_700_000_000_000}
    monkeypatch.setattr("shared.budgets.now_ms", lambda: clock["now"])
    monkeypatch.setenv("REQUEST_DEADLINE_S", "1")
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "0.4")

    async def sleep(_seconds: float) -> None:
        """Skip retry backoff so the deadline is spent on the silent socket.

        Used by: this test, patched over gateway.chat._sleep.
        Changing this: adds the backoff on top of the socket timeout and can hide the hold.
        Test: `uv run pytest tests/test_judge.py::test_an_expired_hold_no_longer_blocks`.
        """
        return None

    monkeypatch.setattr("gateway.chat._sleep", sleep)
    mock = os.environ["SARVAM_BASE_URL"]
    for name in ("XAI", "GROQ", "OPENAI"):
        monkeypatch.setenv(f"{name}_API_KEY", "")
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(8)
    monkeypatch.setenv("SARVAM_BASE_URL", f"http://127.0.0.1:{sock.getsockname()[1]}/v1")
    body = {"model": "auto", "messages": [{"role": "user", "content": "hold-please"}], "max_tokens": 16}
    try:
        sarvam = next(provider for provider in load_providers() if provider.name == "sarvam")
        milli, _tokens, _cap = reserve_cost(body, [sarvam], "auto", "best_quality", usd_inr())
        budget = format(Decimal(milli) / Decimal(1000), "f")
        key = _team(origin, {"rpm": 100, "budget_inr": budget})
        dead = _post(origin, key, body, timeout=20)
        assert dead.status_code == 503, dead.text
        assert dead.json()["error"]["code"] == "providers_unavailable"
        blocked = _post(origin, key, body, timeout=20)
        assert blocked.status_code == 429, blocked.text
        assert blocked.json()["error"]["type"] == "budget_exceeded"
        clock["now"] += 1_000 + 30_000 + 1
        monkeypatch.setenv("SARVAM_BASE_URL", mock)
        monkeypatch.setenv("PROVIDER_TIMEOUT_S", "60")
        fitted = _post(origin, key, body, timeout=20)
        assert fitted.status_code == 200, fitted.text
    finally:
        sock.close()


def test_pii_is_absent_from_the_recorded_body(origin: str) -> None:
    """Assert email, PAN, Aadhaar, and phone are placeholders, and [PHONE_1] stays.

    Used by: pytest. Production code does not call it.
    Changing this: stores a raw span on the trace, or rewrites a numbered agent token.
    Test: `uv run pytest tests/test_judge.py::test_pii_is_absent_from_the_recorded_body`.
    """
    key = _team(origin)
    raw = "user.person@example.com ABCDE1234F 234567890123 9123456780 [PHONE_1]"
    marker = "pii-marker"
    response = _post(
        origin,
        key,
        {"model": "auto", "messages": [{"role": "user", "content": f"{marker} {raw}"}]},
    )
    assert response.status_code == 200, response.text
    rows = _wait_rows(origin, marker, 1)
    blob = json.dumps(rows[0]["messages"], default=str)
    for secret in ("user.person@example.com", "ABCDE1234F", "234567890123", "9123456780"):
        assert secret not in blob
    for placeholder in ("[EMAIL]", "[PAN]", "[AADHAAR]", "[PHONE]", "[PHONE_1]"):
        assert placeholder in blob


def test_a_grouped_aadhaar_is_stored_as_aadhaar(origin: str) -> None:
    """Assert a 12-digit group is stored as [AADHAAR] and not as [PHONE].

    Used by: pytest. Production code does not call it.
    Changing this: lets the phone pattern consume part of an Aadhaar.
    Test: `uv run pytest tests/test_judge.py::test_a_grouped_aadhaar_is_stored_as_aadhaar`.
    """
    key = _team(origin)
    marker = "aadhaar-group"
    response = _post(
        origin,
        key,
        {"model": "auto", "messages": [{"role": "user", "content": f"{marker} id 2345 6789 0123 end"}]},
    )
    assert response.status_code == 200, response.text
    rows = _wait_rows(origin, marker, 1)
    blob = json.dumps(rows[0]["messages"], default=str)
    assert "2345 6789 0123" not in blob
    assert "[AADHAAR]" in blob
    assert "[PHONE]" not in blob


def test_blocked_topic_never_reaches_a_provider(origin: str) -> None:
    """Assert a blocked topic is 400 policy_violation and the trace has no provider.

    Used by: pytest. Production code does not call it.
    Changing this: calls a provider for a blocked topic, or blocks a message that does not contain it.
    Test: `uv run pytest tests/test_judge.py::test_blocked_topic_never_reaches_a_provider`.
    """
    key = _team(origin, {"blocked_topics": ["zephyr"]})
    denied = _post(
        origin,
        key,
        {"model": "auto", "messages": [{"role": "user", "content": "see the zephyr"}]},
    )
    assert denied.status_code == 400, denied.text
    assert denied.json()["error"]["type"] == "policy_violation"
    assert denied.json()["error"]["code"] == "policy_violation"
    rows = _wait_rows(origin, "zephyr", 1)
    assert rows[0]["error_type"] == "policy_violation"
    assert rows[0]["provider"] in {"", None}
    allowed = _post(origin, key, {"model": "auto", "messages": [{"role": "user", "content": "ordinary hello"}]})
    assert allowed.status_code == 200, allowed.text


def test_schema_repair_returns_valid_json(origin: str) -> None:
    """Assert one repair call replaces broken JSON with an object that matches the schema.

    Used by: pytest. Production code does not call it.
    Changing this: returns the broken text, or repairs more than the one extra call.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json`.
    """
    key = _team(origin)
    response = _post(
        origin,
        key,
        {
            "model": "grok-4.7",
            "temperature": 0.7,
            "response_format": SCHEMA,
            "messages": [{"role": "user", "content": "SCHEMA_BAD please"}],
        },
    )
    assert response.status_code == 200, response.text
    assert response.json()["choices"][0]["message"]["content"] == '{"decision":"ok"}'


def test_a_failed_schema_repair_adds_an_error(origin: str) -> None:
    """Assert a repair that is still invalid returns the original body plus an error field.

    Used by: pytest. Production code does not call it.
    Changing this: hides the failure, or drops the original choices.
    Test: `uv run pytest tests/test_judge.py::test_a_failed_schema_repair_adds_an_error`.
    """
    key = _team(origin)
    response = _post(
        origin,
        key,
        {
            "model": "grok-4.7",
            "temperature": 0.7,
            "response_format": SCHEMA,
            "messages": [{"role": "user", "content": "SCHEMA_BAD STILL_BAD"}],
        },
    )
    assert response.status_code == 200, response.text
    body = response.json()
    assert body["choices"][0]["message"]["content"] == "not-json"
    assert body["error"]["code"] == "schema_invalid"


def test_stream_schema_repair_emits_one_clean_sequence(origin: str) -> None:
    """Assert a streamed schema request emits the repaired JSON and not the broken text.

    Used by: pytest. Production code does not call it.
    Changing this: proxies the broken provider stream to the client.
    Test: `uv run pytest tests/test_judge.py::test_stream_schema_repair_emits_one_clean_sequence`.
    """
    key = _team(origin)
    response = _post(
        origin,
        key,
        {
            "model": "grok-4.7",
            "stream": True,
            "temperature": 0.7,
            "response_format": SCHEMA,
            "messages": [{"role": "user", "content": "SCHEMA_BAD stream"}],
        },
    )
    assert response.status_code == 200, response.text
    assert _content_from_sse(response.text) == '{"decision":"ok"}'
    assert "not-json" not in response.text
    assert "data: [DONE]" in response.text


def test_cache_isolation_exact_hit_order_miss_and_redacted_miss(origin: str) -> None:
    """Assert a second team misses, exact text hits, an order id misses, and a phone misses twice.

    Used by: pytest. Production code does not call it.
    Changing this: shares a cache row across teams, hits a different order id, or stores a phone.
    Test: `uv run pytest tests/test_judge.py::test_cache_isolation_exact_hit_order_miss_and_redacted_miss`.
    """
    first = _team(origin)
    question = "Where is warehouse nine in the north yard?"
    opened = _post(origin, first, {"model": "auto", "messages": [{"role": "user", "content": question}]})
    assert opened.status_code == 200, opened.text
    _wait_rows(origin, question, 1)
    again = _post(origin, first, {"model": "auto", "messages": [{"role": "user", "content": question}]})
    assert again.status_code == 200, again.text
    rows = _wait_rows(origin, question, 2)
    assert rows[0]["cache_hit"] is True
    assert rows[1]["cache_hit"] is False
    assert rows[0]["prompt_tokens"] == rows[1]["prompt_tokens"]
    assert rows[0]["completion_tokens"] == rows[1]["completion_tokens"]
    second = _team(origin)
    other = _post(origin, second, {"model": "auto", "messages": [{"role": "user", "content": question}]})
    assert other.status_code == 200, other.text
    isolated = _wait_rows(origin, question, 3)
    assert isolated[0]["cache_hit"] is False
    assert isolated[0]["team_id"] != rows[0]["team_id"]
    order_a = _post(
        origin,
        first,
        {"model": "auto", "messages": [{"role": "user", "content": "Refund order 1001"}]},
    )
    assert order_a.status_code == 200, order_a.text
    _wait_rows(origin, "Refund order 1001", 1)
    order_b = _post(
        origin,
        first,
        {"model": "auto", "messages": [{"role": "user", "content": "refund order 1002"}]},
    )
    assert order_b.status_code == 200, order_b.text
    missed = _wait_rows(origin, "refund order 1002", 1)
    assert missed[0]["cache_hit"] is False
    phone = "Call 9876543210 now"
    for _ in range(2):
        sent = _post(origin, first, {"model": "auto", "messages": [{"role": "user", "content": phone}]})
        assert sent.status_code == 200, sent.text
    phone_rows = _wait_rows(origin, "[PHONE]", 2)
    assert phone_rows[0]["cache_hit"] is False
    assert phone_rows[1]["cache_hit"] is False
    blob = json.dumps(phone_rows[0]["messages"], default=str)
    assert "9876543210" not in blob


def test_prompt_promote_is_visible_on_the_next_call(origin: str) -> None:
    """Assert promoting a version changes the next active render without a restart.

    Used by: pytest. Production code does not call it.
    Changing this: keeps rendering the previous active template after promote.
    Test: `uv run pytest tests/test_judge.py::test_prompt_promote_is_visible_on_the_next_call`.
    """
    created = httpx.post(
        origin + "/api/prompts",
        json={"name": "judgepromote", "template": "alpha-line {{word}}", "status": "active"},
        timeout=30,
    )
    assert created.status_code == 200, created.text
    drafted = httpx.post(
        origin + "/api/prompts/judgepromote/versions",
        json={"template": "beta-line {{word}}"},
        timeout=30,
    )
    assert drafted.status_code == 200, drafted.text
    key = _team(origin)
    body = {
        "model": "grok-4.7",
        "messages": [{"role": "user", "content": "promote-before"}],
        "prompt": {"variables": {"word": "pong"}},
    }
    before = _post(origin, key, body, {"X-Tomato-Prompt": "judgepromote@active"})
    assert before.status_code == 200, before.text
    shown = _wait_rows(origin, "promote-before", 1)
    assert "alpha-line pong" in json.dumps(shown[0]["messages"], default=str)
    promoted = httpx.post(origin + "/api/prompts/judgepromote/promote", json={"version": 2}, timeout=30)
    assert promoted.status_code == 200, promoted.text
    assert promoted.json()["active"] == 2
    after_body = {
        "model": "grok-4.7",
        "messages": [{"role": "user", "content": "promote-after"}],
        "prompt": {"variables": {"word": "pong"}},
    }
    after = _post(origin, key, after_body, {"X-Tomato-Prompt": "judgepromote@active"})
    assert after.status_code == 200, after.text
    flipped = _wait_rows(origin, "promote-after", 1)
    rendered = json.dumps(flipped[0]["messages"], default=str)
    assert "beta-line pong" in rendered
    assert "alpha-line pong" not in rendered


def test_eval_comparison_uses_the_eval_team(origin: str) -> None:
    """Assert the comparison has both versions and both models, on the eval runner's team.

    Used by: pytest. Production code does not call it.
    Changing this: scores with the judge team key, or drops a version or a model from the comparison.
    Test: `uv run pytest tests/test_judge.py::test_eval_comparison_uses_the_eval_team`.
    """
    created = httpx.post(
        origin + "/api/prompts",
        json={"name": "judgeeval", "template": "judge-v1 {{word}}", "status": "active"},
        timeout=30,
    )
    assert created.status_code == 200, created.text
    drafted = httpx.post(
        origin + "/api/prompts/judgeeval/versions",
        json={"template": "judge-v2 {{word}}"},
        timeout=30,
    )
    assert drafted.status_code == 200, drafted.text
    dataset = httpx.post(
        origin + "/api/eval/datasets",
        json={"name": "judge-ping", "cases": [{"variables": {"word": "pong"}, "expected": "pong"}]},
        timeout=30,
    )
    assert dataset.status_code == 200, dataset.text
    queued = httpx.post(
        origin + "/api/eval/runs",
        json={
            "dataset_id": dataset.json()["id"],
            "prompt": "judgeeval",
            "version_a": 1,
            "version_b": 2,
            "model_a": "grok-4.7",
            "model_b": "openai/gpt-oss-20b",
        },
        timeout=30,
    )
    assert queued.status_code == 200, queued.text
    run_id = queued.json()["id"]
    deadline = time.monotonic() + 20
    view: dict[str, object] = {}
    while time.monotonic() < deadline:
        fetched = httpx.get(origin + f"/api/eval/runs/{run_id}", timeout=30)
        assert fetched.status_code == 200, fetched.text
        loaded = fetched.json()
        assert isinstance(loaded, dict)
        view = loaded
        if view.get("status") in {"done", "failed"}:
            break
        time.sleep(0.1)
    assert view.get("status") == "done", view
    pairs = {(int(row["version"]), str(row["model"])) for row in view["comparison"]}  # type: ignore[index, union-attr]
    assert pairs == {
        (1, "grok-4.7"),
        (1, "openai/gpt-oss-20b"),
        (2, "grok-4.7"),
        (2, "openai/gpt-oss-20b"),
    }
    rows = _wait_rows(origin, "judge-v1", 1)
    assert rows[0]["team_name"] == "tomato-eval-runner"


def test_trace_row_is_on_the_dashboard(origin: str) -> None:
    """Assert one completion shows up on the dashboard for that team, with provider token totals.

    Used by: pytest. Production code does not call it.
    Changing this: hides the call from its team, or drops the provider usage.
    Test: `uv run pytest tests/test_judge.py::test_trace_row_is_on_the_dashboard`.
    """
    key = _team(origin)
    marker = "trace-marker"
    response = _post(origin, key, {"model": "auto", "messages": [{"role": "user", "content": marker}]})
    assert response.status_code == 200, response.text
    rows = _wait_rows(origin, marker, 1)
    assert rows[0]["status"] == "success"
    assert rows[0]["prompt_tokens"] == USAGE["prompt_tokens"]
    assert rows[0]["completion_tokens"] == USAGE["completion_tokens"]
    assert rows[0]["usage_source"] == "provider"
    assert rows[0]["provider"] == "xai"
