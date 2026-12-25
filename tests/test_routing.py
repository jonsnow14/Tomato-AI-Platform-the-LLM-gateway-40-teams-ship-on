"""Phase 2: policy order, chaos fallback, retries, and the circuit breaker."""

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

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql
from redis.asyncio import Redis

from control.app import app as control_app
from gateway.app import app as gateway_app
from gateway.chat import chaos_target
from shared.auth import read_snapshot, write_snapshot
from shared.breaker import breaker_key
from shared.keys import hash_key
from shared.migrate import apply_migrations
from shared.providers import ModelSpec, Provider, load_providers
from shared.routing import order_providers, pin_primary, retry_wait_s
from shared.usage import read_usage

USAGE = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}
PROVIDER_NAMES = ("xai", "groq", "sarvam", "openai")
VENDOR_KEYS = {
    "xai": "vendor-xai",
    "groq": "vendor-groq",
    "sarvam": "vendor-sarvam",
    "openai": "vendor-openai",
}


class ScriptedHandler(BaseHTTPRequestHandler):
    calls: list[dict[str, object]] = []
    script: list[dict[str, object]] = []
    fail_xai = 0

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        authorization = self.headers.get("Authorization")
        ScriptedHandler.calls.append(
            {
                "path": self.path,
                "authorization": authorization,
                "body": body,
            }
        )
        if authorization == "Bearer vendor-xai" and ScriptedHandler.fail_xai > 0:
            ScriptedHandler.fail_xai -= 1
            self._send(500, b'{"error":{"message":"down"}}', "application/json")
            return
        spec = ScriptedHandler.script.pop(0) if ScriptedHandler.script else {}
        if spec.get("drop"):
            self._drop()
            return
        status = int(spec.get("status", 200))
        if status >= 400:
            payload = json.dumps(spec.get("json") or {"error": {"message": "down"}}).encode()
            content_type = "application/json"
        elif body.get("stream"):
            payload = _sse(str(body.get("model")))
            content_type = "text/event-stream"
        else:
            payload = json.dumps(_ok(str(body.get("model")))).encode()
            content_type = "application/json"
        self._send(status, payload, content_type, spec.get("headers"))

    def _send(self, status: int, payload: bytes, content_type: str, extra: object = None) -> None:
        self.send_response(status)
        if isinstance(extra, dict):
            for key, value in extra.items():
                self.send_header(str(key), str(value))
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _drop(self) -> None:
        line = b'data: {"id":"chatcmpl-drop","choices":[{"delta":{"content":"hi"}}]}\n\n'
        self.send_response(200)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Content-Length", "200")
        self.end_headers()
        self.wfile.write(line)
        self.wfile.flush()
        try:
            self.connection.shutdown(socket.SHUT_RDWR)
        except OSError:
            return

    def log_message(self, format: str, *args: object) -> None:
        return


def _ok(model: str) -> dict[str, object]:
    return {
        "id": "chatcmpl-text",
        "model": model,
        "choices": [{"message": {"role": "assistant", "content": "hello"}}],
        "usage": USAGE,
    }


def _sse(model: str) -> bytes:
    first = {"id": "chatcmpl-stream", "model": model, "choices": [{"delta": {"content": "hi"}}]}
    final = {"id": "chatcmpl-stream", "model": model, "choices": [], "usage": USAGE}
    return f"data: {json.dumps(first)}\n\ndata: {json.dumps(final)}\n\ndata: [DONE]\n\n".encode()


def _with_database(url: str, name: str) -> str:
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


def _routing_keys() -> list[str]:
    keys = ["quality:rank"]
    for name in PROVIDER_NAMES:
        keys.extend(
            [
                breaker_key(name),
                f"breaker:{name}:events",
                f"breaker:{name}:probe",
                f"latency:{name}",
            ]
        )
    return keys


def _run_redis(callback: object) -> object:
    async def run() -> object:
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            return await callback(client)  # type: ignore[operator]
        finally:
            await client.aclose()

    return asyncio.run(run())


def _clear_routing() -> None:
    if not os.environ.get("REDIS_URL"):
        return

    async def clear(client: Redis) -> None:
        await client.delete(*_routing_keys())

    _run_redis(clear)


@pytest.fixture(autouse=True)
def _reset_routing_state() -> Iterator[None]:
    _clear_routing()
    ScriptedHandler.calls = []
    ScriptedHandler.script = []
    ScriptedHandler.fail_xai = 0
    yield
    _clear_routing()


@pytest.fixture()
def database_url() -> Iterator[str]:
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    name = "tomato_p2_" + uuid.uuid4().hex[:12]
    admin = _with_database(base, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    url = _with_database(base, name)
    apply_migrations(url)
    try:
        yield url
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture()
def mock_provider() -> Iterator[str]:
    server = ThreadingHTTPServer(("127.0.0.1", 0), ScriptedHandler)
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
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("TOMATO_EVAL_HOOKS", "1")
    monkeypatch.setenv("USD_INR", "84")
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "60")
    for name, key in VENDOR_KEYS.items():
        monkeypatch.setenv(f"{name.upper()}_API_KEY", key)
        monkeypatch.setenv(f"{name.upper()}_BASE_URL", mock_provider)
    return database_url


def _key(database_url: str, policy: str = "best_quality") -> str:
    created = TestClient(control_app).post("/api/eval/team", json={})
    assert created.status_code == 200
    api_key = created.json()["api_key"]
    if policy != "best_quality":
        snapshot = asyncio.run(read_snapshot(hash_key(api_key)))
        assert snapshot is not None
        snapshot["policy"] = policy
        asyncio.run(write_snapshot(hash_key(api_key), snapshot))
        with psycopg.connect(database_url) as conn:
            conn.execute("UPDATE teams SET policy = %s", (policy,))
    return str(api_key)


def _post(
    api_key: str,
    model: str,
    *,
    chaos: str | None = None,
    stream: bool = False,
) -> object:
    headers = {"Authorization": f"Bearer {api_key}"}
    if chaos:
        headers["X-Tomato-Chaos"] = f"fail-provider={chaos}"
    client = TestClient(gateway_app)
    body = {"model": model, "messages": [{"role": "user", "content": "hi"}]}
    if stream:
        body["stream"] = True
        with client.stream("POST", "/v1/chat/completions", headers=headers, json=body) as response:
            return response.status_code, response.read().decode()
    response = client.post("/v1/chat/completions", headers=headers, json=body)
    return response.status_code, response.json()


def _no_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    async def sleep(_seconds: float) -> None:
        return None

    monkeypatch.setattr("gateway.chat._sleep", sleep)


def test_prices_rank_cheapest_and_seeds_cover_the_other_policies() -> None:
    providers = load_providers()
    cheapest = [provider.name for provider in order_providers(providers, "cheapest", {}, {}, Decimal("84"))]
    assert cheapest == ["sarvam", "groq", "openai", "xai"]
    fastest = [provider.name for provider in order_providers(providers, "fastest", {}, {})]
    assert fastest == ["groq", "xai", "sarvam", "openai"]
    quality = [provider.name for provider in order_providers(providers, "best_quality", {}, {})]
    assert quality == ["xai", "groq", "sarvam", "openai"]
    ranked = order_providers(providers, "best_quality", {}, {"groq": 9, "openai": 2})
    assert [provider.name for provider in ranked] == ["groq", "openai", "xai", "sarvam"]
    measured = order_providers(providers, "fastest", {"openai": 4, "groq": 40}, {})
    assert [provider.name for provider in measured][:2] == ["openai", "groq"]
    # A fallback sample does not remove the Groq cold-start seed.
    partial = [provider.name for provider in order_providers(providers, "fastest", {"xai": 12}, {})]
    assert partial[:2] == ["groq", "xai"]


def test_same_output_price_breaks_ties_on_input() -> None:
    left = Provider(
        "left",
        "http://example",
        "k",
        (ModelSpec("m", "30", "20", "inr"),),
        (("cheapest", "m"), ("fastest", "m"), ("best_quality", "m")),
        1,
    )
    right = Provider(
        "right",
        "http://example",
        "k",
        (ModelSpec("m", "10", "20", "inr"),),
        (("cheapest", "m"), ("fastest", "m"), ("best_quality", "m")),
        1,
    )
    ordered = order_providers((left, right), "cheapest", {}, {}, Decimal("84"))
    assert [provider.name for provider in ordered] == ["right", "left"]


def test_a_known_model_is_pinned_and_retry_after_wins() -> None:
    order = pin_primary(order_providers(load_providers(), "cheapest", {}, {}, Decimal("84")), "gpt-6-luna")
    assert [provider.name for provider in order] == ["openai", "sarvam", "groq", "xai"]
    assert retry_wait_s(1, None, 10, jitter_s=0) == 0.2
    assert retry_wait_s(2, None, 10, jitter_s=0) == 0.8
    assert retry_wait_s(1, 0.05, 10, jitter_s=0) == 0.05
    assert retry_wait_s(1, 9, 10, jitter_s=0) == 9
    assert retry_wait_s(2, None, 0.5, jitter_s=0) is None
    assert retry_wait_s(1, 0.01, 0.005, jitter_s=0) is None
    assert chaos_target("fail-provider=xai", {"xai", "groq"}) == "xai"
    assert chaos_target("fail-provider=other", {"xai"}) is None


def test_chaos_falls_back_and_the_next_call_still_prefers_the_policy(stack: str) -> None:
    api_key = _key(stack)
    status, body = _post(api_key, "auto", chaos="xai")
    assert status == 200
    assert isinstance(body, dict)
    assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-groq"
    assert ScriptedHandler.calls[-1]["body"]["model"] == "openai/gpt-oss-120b"  # type: ignore[index]
    assert all(call["authorization"] != "Bearer vendor-xai" for call in ScriptedHandler.calls)

    ScriptedHandler.calls = []
    status, body = _post(api_key, "auto")
    assert status == 200
    assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-xai"
    assert ScriptedHandler.calls[-1]["body"]["model"] == "grok-4.7"  # type: ignore[index]

    async def xai_failures(client: Redis) -> int:
        members = await client.zrange("breaker:xai:events", 0, -1)
        return sum(1 for member in members if str(member).startswith("fail:"))

    assert _run_redis(xai_failures) == 0

    async def wipe_latency(client: Redis) -> None:
        await client.delete(*[f"latency:{name}" for name in PROVIDER_NAMES])

    _run_redis(wipe_latency)
    fast = _key(stack, "fastest")
    ScriptedHandler.calls = []
    status, _body = _post(fast, "auto", chaos="groq")
    assert status == 200
    assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-xai"
    assert ScriptedHandler.calls[-1]["body"]["model"] == "grok-4.3"  # type: ignore[index]
    ScriptedHandler.calls = []
    status, _body = _post(fast, "auto")
    assert status == 200
    assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-groq"
    assert ScriptedHandler.calls[-1]["body"]["model"] == "openai/gpt-oss-20b"  # type: ignore[index]


def test_chaos_on_a_pinned_model_sends_the_other_providers_default(stack: str) -> None:
    api_key = _key(stack)
    status, _body = _post(api_key, "grok-4.7", chaos="xai")
    assert status == 200
    outbound = ScriptedHandler.calls[-1]["body"]["model"]  # type: ignore[index]
    assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-groq"
    assert outbound in {"openai/gpt-oss-20b", "openai/gpt-oss-120b"}
    assert outbound != "grok-4.7"

    fast = _key(stack, "fastest")
    ScriptedHandler.calls = []
    status, _body = _post(fast, "openai/gpt-oss-20b", chaos="groq")
    assert status == 200
    outbound = ScriptedHandler.calls[-1]["body"]["model"]  # type: ignore[index]
    assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-xai"
    assert outbound in {"grok-4.3", "grok-4.5", "grok-4.6", "grok-4.7"}
    assert outbound == "grok-4.3"


def test_chaos_for_every_provider_name_still_returns_200(stack: str) -> None:
    api_key = _key(stack)
    for name in PROVIDER_NAMES:
        ScriptedHandler.calls = []
        status, _body = _post(api_key, "auto", chaos=name)
        assert status == 200
        assert ScriptedHandler.calls[-1]["authorization"] != f"Bearer {VENDOR_KEYS[name]}"


def test_cheapest_and_measured_fastest_pick_that_providers_default(stack: str) -> None:
    cheap = _key(stack, "cheapest")
    status, _body = _post(cheap, "auto")
    assert status == 200
    assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-sarvam"
    assert ScriptedHandler.calls[-1]["body"]["model"] == "sarvam-105b"  # type: ignore[index]

    async def seed(client: Redis) -> None:
        for name in PROVIDER_NAMES:
            await client.delete(f"latency:{name}")
        await client.lpush("latency:openai", "5")
        await client.lpush("latency:groq", "80")

    _run_redis(seed)
    fast = _key(stack, "fastest")
    ScriptedHandler.calls = []
    status, _body = _post(fast, "not-a-real-model")
    assert status == 200
    assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-openai"
    assert ScriptedHandler.calls[-1]["body"]["model"] == "gpt-6.1-terra"  # type: ignore[index]


def test_retries_then_the_next_provider_and_a_missing_model_swaps_once(
    stack: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _no_backoff(monkeypatch)
    api_key = _key(stack)
    ScriptedHandler.script = [{"status": 500}, {"status": 500}, {"status": 500}]
    status, _body = _post(api_key, "auto")
    assert status == 200
    auths = [call["authorization"] for call in ScriptedHandler.calls]
    assert auths[:3] == ["Bearer vendor-xai"] * 3
    assert auths[3] == "Bearer vendor-groq"
    assert all(call["body"]["model"] == "grok-4.7" for call in ScriptedHandler.calls[:3])  # type: ignore[index]

    ScriptedHandler.calls = []
    ScriptedHandler.script = [
        {
            "status": 400,
            "json": {
                "error": {
                    "message": "The model `grok-4.5` does not exist",
                    "type": "invalid_request_error",
                    "code": "model_not_found",
                }
            },
        }
    ]
    status, _body = _post(api_key, "grok-4.5")
    assert status == 200
    assert [call["body"]["model"] for call in ScriptedHandler.calls] == ["grok-4.5", "grok-4.7"]  # type: ignore[index]
    assert all(call["authorization"] == "Bearer vendor-xai" for call in ScriptedHandler.calls)

    async def failures(client: Redis) -> int:
        members = await client.zrange("breaker:xai:events", 0, -1)
        return sum(1 for member in members if str(member).startswith("fail:"))

    assert _run_redis(failures) == 3


def test_other_4xx_is_final_and_does_not_count(stack: str) -> None:
    api_key = _key(stack)
    ScriptedHandler.script = [
        {
            "status": 400,
            "json": {"error": {"message": "bad messages", "type": "invalid_request_error", "code": "invalid"}},
        }
    ]
    status, body = _post(api_key, "auto")
    assert status == 400
    assert isinstance(body, dict)
    assert body["error"]["code"] == "invalid"
    assert len(ScriptedHandler.calls) == 1

    async def failures(client: Redis) -> int:
        return int(await client.zcard("breaker:xai:events"))

    assert _run_redis(failures) == 0


def test_stream_fallback_keeps_the_provider_usage(stack: str) -> None:
    api_key = _key(stack)
    status, raw = _post(api_key, "auto", chaos="xai", stream=True)
    assert status == 200
    assert isinstance(raw, str)
    chunks = []
    for line in raw.splitlines():
        if line.startswith("data:"):
            piece = line[5:].strip()
            if piece and piece != "[DONE]":
                chunks.append(json.loads(piece))
    usage_chunk = next(chunk for chunk in chunks if chunk.get("usage"))
    assert usage_chunk["usage"] == USAGE
    stored = asyncio.run(read_usage("chatcmpl-stream"))
    assert stored is not None
    assert stored["provider"] == "groq"
    assert stored["outbound_model"] == "openai/gpt-oss-120b"
    assert stored["usage"] == USAGE
    assert ScriptedHandler.calls[-1]["body"]["stream_options"]["include_usage"] is True  # type: ignore[index]


def test_a_dropped_stream_does_not_call_the_next_provider(stack: str) -> None:
    api_key = _key(stack)
    ScriptedHandler.script = [{"drop": True}]
    status, raw = _post(api_key, "grok-4.7", stream=True)
    assert status == 200
    assert isinstance(raw, str)
    assert "hi" in raw
    assert "provider_error" in raw
    assert len(ScriptedHandler.calls) == 1
    assert ScriptedHandler.calls[0]["authorization"] == "Bearer vendor-xai"


def test_a_failed_probe_doubles_the_open_window(
    stack: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _no_backoff(monkeypatch)
    clock = {"now": 1_700_000_000_000}
    monkeypatch.setattr("shared.breaker.now_ms", lambda: clock["now"])
    api_key = _key(stack)
    ScriptedHandler.fail_xai = 6
    for _ in range(2):
        status, _body = _post(api_key, "auto")
        assert status == 200
        assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-groq"

    async def state_of(client: Redis) -> dict[str, str]:
        raw = await client.hgetall("breaker:xai")
        return {str(key): str(value) for key, value in raw.items()}

    opened = _run_redis(state_of)
    assert isinstance(opened, dict)
    assert opened["state"] == "open"
    assert opened["open_ms"] == "30000"
    clock["now"] += 30_001
    ScriptedHandler.fail_xai = 1
    status, _body = _post(api_key, "auto")
    assert status == 200
    reopened = _run_redis(state_of)
    assert isinstance(reopened, dict)
    assert reopened["state"] == "open"
    assert reopened["open_ms"] == "60000"


def test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it(
    stack: str,
    mock_provider: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _no_backoff(monkeypatch)
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "0.5")
    clock = {"now": 1_700_000_000_000}
    monkeypatch.setattr("shared.breaker.now_ms", lambda: clock["now"])
    api_key = _key(stack)
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(32)
    monkeypatch.setenv("XAI_BASE_URL", f"http://127.0.0.1:{sock.getsockname()[1]}/v1")
    try:
        for _ in range(2):
            started = time.monotonic()
            status, _body = _post(api_key, "auto")
            assert status == 200
            assert time.monotonic() - started > 0.5
            assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-groq"
        ScriptedHandler.calls = []
        started = time.monotonic()
        status, _body = _post(api_key, "auto")
        elapsed = time.monotonic() - started
        assert status == 200
        assert elapsed < 0.3
        assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-groq"

        async def opened(client: Redis) -> dict[str, str]:
            raw = await client.hgetall("breaker:xai")
            return {str(key): str(value) for key, value in raw.items()}

        state = _run_redis(opened)
        assert isinstance(state, dict)
        assert state["state"] == "open"
        assert int(state["open_ms"]) == 30_000

        clock["now"] += 30_001
        monkeypatch.setenv("XAI_BASE_URL", mock_provider)
        ScriptedHandler.calls = []
        status, _body = _post(api_key, "auto")
        assert status == 200
        assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-xai"
        assert ScriptedHandler.calls[-1]["body"]["model"] == "grok-4.7"  # type: ignore[index]

        async def closed(client: Redis) -> tuple[str | None, int]:
            current = await client.hget("breaker:xai", "state")
            events = int(await client.zcard("breaker:xai:events"))
            return (None if current is None else str(current)), events

        current, events = _run_redis(closed)  # type: ignore[misc]
        assert current == "closed"
        assert events == 0

        ScriptedHandler.calls = []
        status, _body = _post(api_key, "auto")
        assert status == 200
        assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-xai"
    finally:
        sock.close()
