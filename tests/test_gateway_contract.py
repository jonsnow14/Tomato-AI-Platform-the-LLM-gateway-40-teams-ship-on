"""Phase 1 contract: bearer keys, streams with provider usage, and tool calls."""

from __future__ import annotations

import asyncio
import json
import os
import threading
import uuid
from collections.abc import Iterator
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, urlunparse

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql

from control.app import app as control_app
from gateway.app import app as gateway_app
from shared.migrate import apply_migrations
from shared.usage import read_usage

PROVIDER_MODELS = {
    "xai": "grok-4.7",
    "groq": "openai/gpt-oss-20b",
    "sarvam": "sarvam-105b",
    "openai": "gpt-6-luna",
}
VENDOR_KEYS = {
    "xai": "vendor-xai",
    "groq": "vendor-groq",
    "sarvam": "vendor-sarvam",
    "openai": "vendor-openai",
}
USAGE = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}
TOOL_USAGE = {"prompt_tokens": 20, "completion_tokens": 8, "total_tokens": 28}


class ProviderHandler(BaseHTTPRequestHandler):
    """In-process OpenAI-compatible mock. It records each POST and returns a stream, a tool
    call, or a short text completion.

    Used by: the mock_provider fixture, which serves it on 127.0.0.1. The four vendor base URLs
    point at it.
    Changing this: changes what the contract tests believe a provider returned. The calls list is the
    assertion log.
    Test: `uv run pytest tests/test_gateway_contract.py`.
    """
    calls: list[dict[str, object]] = []

    def do_POST(self) -> None:
        """Record the path, Authorization, and JSON body, then answer 200 with SSE, a tool-call
        completion, or a text completion.

        Used by: BaseHTTPRequestHandler when the mock accepts a POST.
        Changing this: hides a wrong vendor key, a wrong path, or a missing include_usage from the
        assertions that read ProviderHandler.calls.
        Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
        """
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length))
        ProviderHandler.calls.append(
            {
                "path": self.path,
                "authorization": self.headers.get("Authorization"),
                "body": body,
            }
        )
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
        """Swallow the stdlib server's request log so the test output stays quiet.

        Used by: BaseHTTPRequestHandler on each mock request.
        Changing this: fills pytest output with one line per provider call. It does not affect the
        response.
        Test: `uv run pytest tests/test_gateway_contract.py`.
        """
        return


def _sse(body: dict[str, object]) -> bytes:
    """Build a two-chunk SSE body plus data: [DONE]. Tool requests include a get_weather
    delta. The last chunk carries USAGE.

    Used by: ProviderHandler.do_POST when the outbound body sets stream.
    Changing this: changes the usage object the contract test compares with Redis, or drops the
    tool-call delta.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider tests/test_gateway_contract.py::test_stream_forwards_tool_call_deltas`.
    """
    request_id = "chatcmpl-stream"
    if body.get("tools"):
        delta = {
            "id": request_id,
            "choices": [
                {
                    "index": 0,
                    "delta": {
                        "tool_calls": [
                            {
                                "index": 0,
                                "id": "call_1",
                                "type": "function",
                                "function": {"name": "get_weather", "arguments": '{"city":"Mumbai"}'},
                            }
                        ]
                    },
                }
            ],
        }
    else:
        delta = {
            "id": request_id,
            "choices": [{"index": 0, "delta": {"role": "assistant", "content": "hi"}}],
        }
    final = {
        "id": request_id,
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
        "usage": USAGE,
    }
    return (
        f"data: {json.dumps(delta)}\n\n".encode()
        + f"data: {json.dumps(final)}\n\n".encode()
        + b"data: [DONE]\n\n"
    )


def _text_response(body: dict[str, object]) -> dict[str, object]:
    """Build a non-stream text completion whose usage is USAGE and whose model is the
    outbound model.

    Used by: ProviderHandler.do_POST when the body is not a stream and has no tools.
    Changing this: changes the completion the auto-model test reads, including the usage object.
    Test: `uv run pytest tests/test_gateway_contract.py::test_auto_uses_xai_default_and_a_known_model_stays_pinned`.
    """
    return {
        "id": "chatcmpl-text",
        "object": "chat.completion",
        "model": body["model"],
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": "hello"},
                "finish_reason": "stop",
            }
        ],
        "usage": USAGE,
    }


def _tool_response(body: dict[str, object]) -> dict[str, object]:
    """Build a non-stream assistant message that calls get_weather and reports TOOL_USAGE.

    Used by: ProviderHandler.do_POST when the body has tools and is not a stream.
    Changing this: stops the tool round-trip from returning the function name the test expects.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
    return {
        "id": "chatcmpl-tool",
        "object": "chat.completion",
        "model": body["model"],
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
                            "function": {"name": "get_weather", "arguments": '{"city":"Mumbai"}'},
                        }
                    ],
                },
                "finish_reason": "tool_calls",
            }
        ],
        "usage": TOOL_USAGE,
    }


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the database_url fixture in this file.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_gateway_contract.py`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


@pytest.fixture()
def database_url() -> Iterator[str]:
    """Create tomato_p1_<id>, apply the repo migrations, yield the URL, and drop the
    database. Skip without DATABASE_URL and REDIS_URL.

    Used by: the stack fixture.
    Changing this: runs the contract tests against the shared tomato database or skips the schema.
    Test: `uv run pytest tests/test_gateway_contract.py`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    name = "tomato_p1_" + uuid.uuid4().hex[:12]
    admin = _with_database(base, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    url = _with_database(base, name)
    apply_migrations(url)
    try:
        yield url
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))


@pytest.fixture()
def mock_provider() -> Iterator[str]:
    """Start ProviderHandler on an ephemeral port and yield http://127.0.0.1:<port>/v1.
    Clear the call log first.

    Used by: the stack fixture.
    Changing this: leaves a real vendor URL in place, so the contract tests call the network.
    Test: `uv run pytest tests/test_gateway_contract.py`.
    """
    ProviderHandler.calls = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), ProviderHandler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}/v1"
    try:
        yield base
    finally:
        server.shutdown()
        thread.join(timeout=2)


@pytest.fixture()
def stack(database_url: str, mock_provider: str, monkeypatch: pytest.MonkeyPatch) -> str:
    """Point DATABASE_URL at the throwaway database, turn eval hooks on, and point every
    vendor key and base URL at the mock.

    Used by: every contract test except the hooks-off test, which only patches the flag.
    Changing this: lets a test talk to a real provider or mint keys with hooks off.
    Test: `uv run pytest tests/test_gateway_contract.py`.
    """
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("TOMATO_EVAL_HOOKS", "1")
    for name, key in VENDOR_KEYS.items():
        monkeypatch.setenv(f"{name.upper()}_API_KEY", key)
        monkeypatch.setenv(f"{name.upper()}_BASE_URL", mock_provider)
    return database_url


def _tool_body(model: str, stream: bool) -> dict[str, object]:
    """Build a chat body with system, user, assistant tool_calls, a tool result, and a
    get_weather tool.

    Used by: the stream and non-stream tool tests.
    Changing this: stops covering the tool role or the tool definition the gateway must forward
    unchanged.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider tests/test_gateway_contract.py::test_stream_forwards_tool_call_deltas`.
    """
    return {
        "model": model,
        "stream": stream,
        "messages": [
            {"role": "system", "content": "Use the tool."},
            {"role": "user", "content": "Weather in Mumbai"},
            {
                "role": "assistant",
                "content": None,
                "tool_calls": [
                    {
                        "id": "call_prev",
                        "type": "function",
                        "function": {"name": "get_weather", "arguments": "{}"},
                    }
                ],
            },
            {"role": "tool", "tool_call_id": "call_prev", "content": "sunny"},
        ],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "get_weather",
                    "parameters": {"type": "object", "properties": {"city": {"type": "string"}}},
                },
            }
        ],
    }


def _parse_sse(raw: str) -> list[dict[str, object]]:
    """Parse data: lines into JSON objects and skip blanks and [DONE].

    Used by: the stream assertions in this file.
    Changing this: hides a usage chunk or a tool-call delta from the assertions.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
    chunks = []
    for line in raw.splitlines():
        if not line.startswith("data:"):
            continue
        piece = line[5:].strip()
        if piece and piece != "[DONE]":
            chunks.append(json.loads(piece))
    return chunks


def test_hooks_are_hidden_when_the_flag_is_off(monkeypatch: pytest.MonkeyPatch) -> None:
    """Assert POST /api/eval/team and GET /api/eval/providers are 404 when
    TOMATO_EVAL_HOOKS is 0.

    Used by: pytest. Production code does not call it.
    Changing this: lets the eval hooks stay on the public origin by default.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_are_hidden_when_the_flag_is_off`.
    """
    monkeypatch.setenv("TOMATO_EVAL_HOOKS", "0")
    client = TestClient(control_app)
    assert client.post("/api/eval/team", json={}).status_code == 404
    assert client.get("/api/eval/providers").status_code == 404


def test_hooks_create_a_key_and_list_providers(stack: str) -> None:
    """Assert a team create returns only a tomato_ key, stores rpm, budget, and topics, and
    lists the four providers.

    Used by: pytest. Production code does not call it.
    Changing this: lets the hook return extra fields, skip the row, or rename a provider.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
    client = TestClient(control_app)
    created = client.post(
        "/api/eval/team",
        json={"rpm": 3, "budget_inr": "1.50", "blocked_topics": ["refund"]},
    )
    assert created.status_code == 200
    api_key = created.json()["api_key"]
    assert api_key.startswith("tomato_")
    assert set(created.json()) == {"api_key"}
    providers = client.get("/api/eval/providers")
    assert providers.status_code == 200
    assert providers.json() == {"providers": ["xai", "groq", "sarvam", "openai"]}
    with psycopg.connect(stack) as conn:
        row = conn.execute(
            "SELECT rpm, budget_inr, blocked_topics FROM teams"
        ).fetchone()
    assert row is not None
    assert row[0] == 3
    assert row[1] == Decimal("1.50")
    assert row[2] == ["refund"]


def test_missing_and_unknown_keys_are_rejected(stack: str) -> None:
    """Assert a missing Authorization is 401 missing_api_key and an unknown bearer is 401
    invalid_api_key.

    Used by: pytest. Production code does not call it.
    Changing this: collapses the two 401 codes or lets an unknown key through.
    Test: `uv run pytest tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected`.
    """
    client = TestClient(gateway_app)
    missing = client.post("/v1/chat/completions", json={"model": "auto", "messages": [{"role": "user", "content": "hi"}]})
    assert missing.status_code == 401
    assert missing.json()["error"]["code"] == "missing_api_key"
    unknown = client.post(
        "/v1/chat/completions",
        headers={"Authorization": "Bearer tomato_nope"},
        json={"model": "auto", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert unknown.status_code == 401
    assert unknown.json()["error"]["code"] == "invalid_api_key"


def test_stream_and_tool_call_for_each_provider(stack: str) -> None:
    """For each known model, assert the stream usage matches the stored usage and the
    vendor key, and assert a tool round-trip forwards the tool role. gpt-6-luna also
    gets reasoning_effort none.

    Used by: pytest. Production code does not call it.
    Changing this: lets a provider lose include_usage, the usage copy, or the tool-call pass-through.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
    control = TestClient(control_app)
    created = control.post("/api/eval/team", json={})
    api_key = created.json()["api_key"]
    gateway = TestClient(gateway_app)
    headers = {"Authorization": f"Bearer {api_key}"}

    for name, model in PROVIDER_MODELS.items():
        ProviderHandler.calls = []
        with gateway.stream(
            "POST",
            "/v1/chat/completions",
            headers=headers,
            json={"model": model, "stream": True, "messages": [{"role": "user", "content": "Say hi"}]},
        ) as response:
            assert response.status_code == 200
            raw = response.read().decode()
        chunks = _parse_sse(raw)
        usage_chunk = next(chunk for chunk in chunks if chunk.get("usage"))
        assert usage_chunk["usage"] == USAGE
        stored = _sync_read(usage_chunk["id"])
        assert stored is not None
        assert stored["provider"] == name
        assert stored["outbound_model"] == model
        assert stored["usage"] == USAGE
        outbound = ProviderHandler.calls[-1]
        assert outbound["authorization"] == f"Bearer {VENDOR_KEYS[name]}"
        assert outbound["body"]["model"] == model
        assert outbound["body"]["stream_options"] == {"include_usage": True}
        assert outbound["path"] == "/v1/chat/completions"

        tool = gateway.post("/v1/chat/completions", headers=headers, json=_tool_body(model, stream=False))
        assert tool.status_code == 200
        message = tool.json()["choices"][0]["message"]
        assert message["tool_calls"][0]["function"]["name"] == "get_weather"
        tool_call = ProviderHandler.calls[-1]
        assert tool_call["body"]["messages"][3]["role"] == "tool"
        assert tool_call["authorization"] == f"Bearer {VENDOR_KEYS[name]}"
        if model == "gpt-6-luna":
            assert tool_call["body"]["reasoning_effort"] == "none"
        else:
            assert "reasoning_effort" not in tool_call["body"]


def test_auto_uses_xai_default_and_a_known_model_stays_pinned(stack: str) -> None:
    """Assert auto and an unknown id go to xAI grok-4.7, and openai/gpt-oss-120b stays on
    Groq with include_usage forced true.

    Used by: pytest. Production code does not call it.
    Changing this: lets a known model be sent to the wrong vendor, or lets the client turn usage off.
    Test: `uv run pytest tests/test_gateway_contract.py::test_auto_uses_xai_default_and_a_known_model_stays_pinned`.
    """
    control = TestClient(control_app)
    api_key = control.post("/api/eval/team", json={}).json()["api_key"]
    gateway = TestClient(gateway_app)
    headers = {"Authorization": f"Bearer {api_key}"}
    for model in ("auto", "not-a-real-model"):
        ProviderHandler.calls = []
        response = gateway.post(
            "/v1/chat/completions",
            headers=headers,
            json={"model": model, "messages": [{"role": "user", "content": "hi"}]},
        )
        assert response.status_code == 200
        assert ProviderHandler.calls[-1]["body"]["model"] == "grok-4.7"
        assert ProviderHandler.calls[-1]["authorization"] == "Bearer vendor-xai"

    response = gateway.post(
        "/v1/chat/completions",
        headers=headers,
        json={
            "model": "openai/gpt-oss-120b",
            "stream": True,
            "stream_options": {"include_usage": False},
            "messages": [{"role": "user", "content": "hi"}],
        },
    )
    assert response.status_code == 200
    assert ProviderHandler.calls[-1]["body"]["model"] == "openai/gpt-oss-120b"
    assert ProviderHandler.calls[-1]["body"]["stream_options"]["include_usage"] is True
    assert ProviderHandler.calls[-1]["authorization"] == "Bearer vendor-groq"


def test_stream_forwards_tool_call_deltas(stack: str) -> None:
    """Assert a streamed tool call still contains the get_weather delta and data: [DONE].

    Used by: pytest. Production code does not call it.
    Changing this: lets the gateway drop tool_calls deltas or eat the DONE marker.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_forwards_tool_call_deltas`.
    """
    control = TestClient(control_app)
    api_key = control.post("/api/eval/team", json={}).json()["api_key"]
    gateway = TestClient(gateway_app)
    with gateway.stream(
        "POST",
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json=_tool_body("grok-4.3", stream=True),
    ) as response:
        raw = response.read().decode()
    chunks = _parse_sse(raw)
    assert chunks[0]["choices"][0]["delta"]["tool_calls"][0]["function"]["name"] == "get_weather"
    assert "data: [DONE]" in raw


def test_bad_role_is_rejected(stack: str) -> None:
    """Assert a message role of developer is 400 invalid_message_role.

    Used by: pytest. Production code does not call it.
    Changing this: lets a role outside system, user, assistant, and tool reach a provider.
    Test: `uv run pytest tests/test_gateway_contract.py::test_bad_role_is_rejected`.
    """
    control = TestClient(control_app)
    api_key = control.post("/api/eval/team", json={}).json()["api_key"]
    gateway = TestClient(gateway_app)
    response = gateway.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={"model": "auto", "messages": [{"role": "developer", "content": "hi"}]},
    )
    assert response.status_code == 400
    assert response.json()["error"]["code"] == "invalid_message_role"


def _sync_read(request_id: object) -> dict[str, object] | None:
    """Read one usage record from Redis on a short-lived event loop.

    Used by: test_stream_and_tool_call_for_each_provider.
    Changing this: makes the test unable to compare the stored usage with the SSE usage chunk.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
    return asyncio.run(read_usage(str(request_id)))
