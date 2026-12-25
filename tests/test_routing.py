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
    """Mock provider that follows a script of statuses, can fail xAI a set number of times,
    and can drop a stream after the first line.

    Used by: the mock_provider fixture in this file. fail_xai counts only Authorization Bearer
    vendor-xai.
    Changing this: makes the retry and breaker tests fail the wrong vendor, so the open-window
    assertions lie.
    Test: `uv run pytest tests/test_routing.py`.
    """
    calls: list[dict[str, object]] = []
    script: list[dict[str, object]] = []
    fail_xai = 0

    def do_POST(self) -> None:
        """Record the call. If fail_xai is set and the key is the xAI vendor key, return 500.
        Otherwise pop one script entry or return 200.

        Used by: BaseHTTPRequestHandler on each mock POST.
        Changing this: attributes a Groq 500 to the xAI breaker, which is what the first probe test got
        wrong before fail_xai existed.
        Test: `uv run pytest tests/test_routing.py::test_a_failed_probe_doubles_the_open_window`.
        """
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
        """Write one HTTP response, including extra headers such as Retry-After, and the body.

        Used by: do_POST for every scripted response that is not a dropped stream.
        Changing this: drops a header the retry parser needs, or writes a length that does not match the
        body.
        Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once`.
        """
        self.send_response(status)
        if isinstance(extra, dict):
            for key, value in extra.items():
                self.send_header(str(key), str(value))
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def _drop(self) -> None:
        """Send one SSE line, claim Content-Length 200, then shut the socket down so the client
        sees a mid-stream failure.

        Used by: do_POST when the script entry sets drop.
        Changing this: makes the dropped-stream test hang or look like a clean completion. The gateway must
        not call the next provider.
        Test: `uv run pytest tests/test_routing.py::test_a_dropped_stream_does_not_call_the_next_provider`.
        """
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
        """Swallow the stdlib server's request log.

        Used by: BaseHTTPRequestHandler on each mock request.
        Changing this: fills pytest output. It does not affect the scripted response.
        Test: `uv run pytest tests/test_routing.py`.
        """
        return


def _ok(model: str) -> dict[str, object]:
    """Build a small non-stream completion that echoes the model and includes USAGE.

    Used by: do_POST for a 200 that is not a stream.
    Changing this: changes the usage object stored on the non-stream fallback paths.
    Test: `uv run pytest tests/test_routing.py::test_chaos_falls_back_and_the_next_call_still_prefers_the_policy`.
    """
    return {
        "id": "chatcmpl-text",
        "model": model,
        "choices": [{"message": {"role": "assistant", "content": "hello"}}],
        "usage": USAGE,
    }


def _sse(model: str) -> bytes:
    """Build a two-event SSE body for a model, with USAGE on the second event and data:
    [DONE].

    Used by: do_POST when the outbound body sets stream and the script is not an error.
    Changing this: changes the usage the stream-fallback test compares with Redis.
    Test: `uv run pytest tests/test_routing.py::test_stream_fallback_keeps_the_provider_usage`.
    """
    first = {"id": "chatcmpl-stream", "model": model, "choices": [{"delta": {"content": "hi"}}]}
    final = {"id": "chatcmpl-stream", "model": model, "choices": [], "usage": USAGE}
    return f"data: {json.dumps(first)}\n\ndata: {json.dumps(final)}\n\ndata: [DONE]\n\n".encode()


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the database_url fixture in this file.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_routing.py`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


def _routing_keys() -> list[str]:
    """List the Redis keys this file is allowed to delete: quality:rank and, per provider,
    the breaker hash, events, probe, and latency list.

    Used by: the clear helper inside _clear_routing.
    Changing this: makes the fixture miss a key, so one test's breaker state leaks into the next, or
    makes it delete unrelated keys.
    Test: `uv run pytest tests/test_routing.py`.
    """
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
    """Run an async Redis callback on a new event loop and close the client.

    Used by: tests that read or write breaker and latency keys.
    Changing this: leaves a Redis client open or hides a callback exception.
    Test: `uv run pytest tests/test_routing.py`.
    """
    async def run() -> object:
        """Open Redis, await the callback, and close the client.

        Used by: _run_redis.
        Changing this: skips the close, so the test process leaks connections.
        Test: `uv run pytest tests/test_routing.py`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            return await callback(client)  # type: ignore[operator]
        finally:
            await client.aclose()

    return asyncio.run(run())


def _clear_routing() -> None:
    """Delete only the routing keys when REDIS_URL is set. Do nothing when it is not.

    Used by: the autouse fixture _reset_routing_state.
    Changing this: lets breaker or latency state leak between tests. It must not flush the whole
    database.
    Test: `uv run pytest tests/test_routing.py`.
    """
    if not os.environ.get("REDIS_URL"):
        return

    async def clear(client: Redis) -> None:
        """Delete the key list from _routing_keys.

        Used by: _clear_routing.
        Changing this: deletes a wider set than the routing keys, including team snapshots.
        Test: `uv run pytest tests/test_routing.py`.
        """
        await client.delete(*_routing_keys())

    _run_redis(clear)


@pytest.fixture(autouse=True)
def _reset_routing_state() -> Iterator[None]:
    """Before and after each test, clear routing keys and reset the mock call log, script,
    and fail_xai counter.

    Used by: pytest, autouse, for every test in this module.
    Changing this: lets a script or a breaker window from one test affect the next.
    Test: `uv run pytest tests/test_routing.py`.
    """
    _clear_routing()
    ScriptedHandler.calls = []
    ScriptedHandler.script = []
    ScriptedHandler.fail_xai = 0
    yield
    _clear_routing()


@pytest.fixture()
def database_url() -> Iterator[str]:
    """Create tomato_p2_<id>, apply migrations, yield the URL, and drop the database. Skip
    without DATABASE_URL and REDIS_URL.

    Used by: the stack fixture.
    Changing this: runs routing tests against the shared tomato database.
    Test: `uv run pytest tests/test_routing.py`.
    """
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
    """Start ScriptedHandler on an ephemeral port and yield its /v1 base URL.

    Used by: the stack fixture and the real-timeout test, which receives the URL so it can point
    xAI back at the mock for the probe.
    Changing this: leaves the timeout test unable to close the breaker against a live mock.
    Test: `uv run pytest tests/test_routing.py`.
    """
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
    """Point DATABASE_URL at the throwaway database, set hooks, USD_INR=84,
    PROVIDER_TIMEOUT_S=60, and point every vendor at the mock.

    Used by: every routing test that takes the stack fixture. The pure unit tests do not.
    Changing this: lets an integration test use a real vendor or a price rate other than 84.
    Test: `uv run pytest tests/test_routing.py`.
    """
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("TOMATO_EVAL_HOOKS", "1")
    monkeypatch.setenv("USD_INR", "84")
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "60")
    for name, key in VENDOR_KEYS.items():
        monkeypatch.setenv(f"{name.upper()}_API_KEY", key)
        monkeypatch.setenv(f"{name.upper()}_BASE_URL", mock_provider)
    return database_url


def _key(database_url: str, policy: str = "best_quality") -> str:
    """Mint a team key through the eval hook. For a policy other than best_quality, write
    it on the Redis snapshot and on the teams row.

    Used by: the integration tests in this file.
    Changing this: leaves the test on best_quality, because authenticate reads the Redis snapshot
    before Postgres.
    Test: `uv run pytest tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default`.
    """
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
    """POST one completion through the gateway test client. A chaos name becomes
    X-Tomato-Chaos: fail-provider=<name>. A stream returns the raw body.

    Used by: the integration tests in this file.
    Changing this: stops sending the chaos header or reads a stream as JSON, so the fallback assertions
    check the wrong response.
    Test: `uv run pytest tests/test_routing.py::test_chaos_falls_back_and_the_next_call_still_prefers_the_policy`.
    """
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
    """Replace gateway.chat._sleep with a no-op so retries do not wait.

    Used by: the retry test, the failed-probe test, and the real-timeout test.
    Changing this: makes those tests sleep through the 200 ms and 800 ms backoffs. The real socket
    timeout is separate and still waits.
    Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once`.
    """
    async def sleep(_seconds: float) -> None:
        """The no-op sleep patched over gateway.chat._sleep.

        Used by: _no_backoff.
        Changing this: reintroduces the backoff delay inside tests that froze the breaker clock.
        Test: `uv run pytest tests/test_routing.py::test_a_failed_probe_doubles_the_open_window`.
        """
        return None

    monkeypatch.setattr("gateway.chat._sleep", sleep)


def test_prices_rank_cheapest_and_seeds_cover_the_other_policies() -> None:
    """Assert cheapest order at USD_INR 84, the fastest and best_quality seeds, quality
    ranks, and that an xAI sample does not pass an unmeasured Groq.

    Used by: pytest. Production code does not call it.
    Changing this: lets a price or seed change reorder providers without a failing unit test.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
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
    """Assert two providers with the same output price are ordered by the lower input
    price.

    Used by: pytest. Production code does not call it.
    Changing this: lets the cheapest tie break ignore input price.
    Test: `uv run pytest tests/test_routing.py::test_same_output_price_breaks_ties_on_input`.
    """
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
    """Assert gpt-6-luna is pinned to OpenAI on a cheapest order, and assert the retry wait
    for 200 ms, 800 ms, Retry-After, and a deadline that cannot fit the wait.

    Used by: pytest. Production code does not call it.
    Changing this: lets pin_primary or retry_wait_s change without a direct assertion.
    Test: `uv run pytest tests/test_routing.py::test_a_known_model_is_pinned_and_retry_after_wins`.
    """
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
    """Assert chaos fail-provider=xai on best_quality uses Groq and records no xAI failure,
    then the next call uses xAI. After clearing latency, fastest chaos on Groq uses xAI
    and the next call uses Groq.

    Used by: pytest. Production code does not call it.
    Changing this: lets chaos open the breaker or lets one latency sample dethrone the fastest seed.
    Test: `uv run pytest tests/test_routing.py::test_chaos_falls_back_and_the_next_call_still_prefers_the_policy`.
    """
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
        """Count breaker:xai:events members that start with fail:.

        Used by: test_chaos_falls_back_and_the_next_call_still_prefers_the_policy. An ok member from
        a later success must not count.
        Changing this: treats a successful xAI call as proof that chaos recorded a failure.
        Test: `uv run pytest tests/test_routing.py::test_chaos_falls_back_and_the_next_call_still_prefers_the_policy`.
        """
        members = await client.zrange("breaker:xai:events", 0, -1)
        return sum(1 for member in members if str(member).startswith("fail:"))

    assert _run_redis(xai_failures) == 0

    async def wipe_latency(client: Redis) -> None:
        """Delete every latency:<provider> list before the fastest half of the chaos test.

        Used by: that same test.
        Changing this: leaves the xAI sample from the first half in place, so fastest no longer starts at
        Groq.
        Test: `uv run pytest tests/test_routing.py::test_chaos_falls_back_and_the_next_call_still_prefers_the_policy`.
        """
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
    """Assert a pinned model is not forwarded when its provider is skipped. The next
    provider sends its own policy default.

    Used by: pytest. Production code does not call it.
    Changing this: lets grok-4.7 be sent to Groq, or lets a Groq id be sent to xAI.
    Test: `uv run pytest tests/test_routing.py::test_chaos_on_a_pinned_model_sends_the_other_providers_default`.
    """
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
    """Assert failing each provider by name still returns 200 from some other provider.

    Used by: pytest. Production code does not call it.
    Changing this: lets one provider name be unknown to chaos_target, so the skipped provider is still
    called.
    Test: `uv run pytest tests/test_routing.py::test_chaos_for_every_provider_name_still_returns_200`.
    """
    api_key = _key(stack)
    for name in PROVIDER_NAMES:
        ScriptedHandler.calls = []
        status, _body = _post(api_key, "auto", chaos=name)
        assert status == 200
        assert ScriptedHandler.calls[-1]["authorization"] != f"Bearer {VENDOR_KEYS[name]}"


def test_cheapest_and_measured_fastest_pick_that_providers_default(stack: str) -> None:
    """Assert a cheapest auto call uses sarvam-105b, and a fastest call with OpenAI faster
    than Groq uses gpt-6.1-terra for an unknown model.

    Used by: pytest. Production code does not call it.
    Changing this: lets cheapest or measured fastest pick the wrong provider default.
    Test: `uv run pytest tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default`.
    """
    cheap = _key(stack, "cheapest")
    status, _body = _post(cheap, "auto")
    assert status == 200
    assert ScriptedHandler.calls[-1]["authorization"] == "Bearer vendor-sarvam"
    assert ScriptedHandler.calls[-1]["body"]["model"] == "sarvam-105b"  # type: ignore[index]

    async def seed(client: Redis) -> None:
        """Clear latency lists and store openai 5 and groq 80 so fastest prefers OpenAI.

        Used by: that same test.
        Changing this: leaves an old sample in place and the assertion checks the wrong provider.
        Test: `uv run pytest tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default`.
        """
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
    """Assert three 500s on xAI then fall back to Groq, and assert a model_not_found on
    grok-4.5 retries once as grok-4.7 on xAI only. The breaker fail count stays 3.

    Used by: pytest. Production code does not call it.
    Changing this: lets retries hop providers too early, or lets a missing model count as a breaker
    failure.
    Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once`.
    """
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
        """Count fail: members on breaker:xai:events.

        Used by: that same test. The three 500s count. The missing-model retry must not.
        Changing this: counts ok members or misses the fail prefix, so the assertion no longer matches the
        breaker.
        Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once`.
        """
        members = await client.zrange("breaker:xai:events", 0, -1)
        return sum(1 for member in members if str(member).startswith("fail:"))

    assert _run_redis(failures) == 3


def test_other_4xx_is_final_and_does_not_count(stack: str) -> None:
    """Assert a 400 that is not a missing model is returned as-is, is the only provider
    call, and adds no breaker event.

    Used by: pytest. Production code does not call it.
    Changing this: lets an ordinary 400 fall back to another provider or open the breaker.
    Test: `uv run pytest tests/test_routing.py::test_other_4xx_is_final_and_does_not_count`.
    """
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
        """Return the cardinality of breaker:xai:events.

        Used by: that same test.
        Changing this: counts the wrong key, so a recorded 400 would still pass.
        Test: `uv run pytest tests/test_routing.py::test_other_4xx_is_final_and_does_not_count`.
        """
        return int(await client.zcard("breaker:xai:events"))

    assert _run_redis(failures) == 0


def test_stream_fallback_keeps_the_provider_usage(stack: str) -> None:
    """Assert a chaos skip of xAI streams Groq's best-quality model and stores that
    provider's usage chunk.

    Used by: pytest. Production code does not call it.
    Changing this: lets a fallback stream drop include_usage or store the skipped provider's name.
    Test: `uv run pytest tests/test_routing.py::test_stream_fallback_keeps_the_provider_usage`.
    """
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
    """Assert a stream that dies after the first line returns 200 with the token and
    provider_error, and that only xAI was called.

    Used by: pytest. Production code does not call it.
    Changing this: lets the gateway fall back after the client has already seen a token.
    Test: `uv run pytest tests/test_routing.py::test_a_dropped_stream_does_not_call_the_next_provider`.
    """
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
    """Open the xAI breaker with two requests of three failures, then advance the frozen
    clock and assert a failed probe doubles open_ms from 30000 to 60000.

    Used by: pytest. Production code does not call it.
    Changing this: lets a failed probe keep the same open window, or treats the initial open_ms of
    30000 as already doubled.
    Test: `uv run pytest tests/test_routing.py::test_a_failed_probe_doubles_the_open_window`.
    """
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
        """Read the breaker:xai hash as strings.

        Used by: that same test, before and after the probe.
        Changing this: hides state or open_ms, so the double is not actually checked.
        Test: `uv run pytest tests/test_routing.py::test_a_failed_probe_doubles_the_open_window`.
        """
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
    """Point xAI at a socket that never accepts, assert two timeouts fall back to Groq and
    open the breaker, assert the third call skips, then assert a probe against the mock
    closes it.

    Used by: pytest. Production code does not call it.
    Changing this: replaces the real timeout with an immediate connect error, or lets the open breaker
    still wait on the socket.
    Test: `uv run pytest tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
    """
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
            """Read the breaker:xai hash after the two real timeouts.

            Used by: that same test.
            Changing this: skips the assertion that the window opened at 30000 ms before the probe.
            Test: `uv run pytest tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
            """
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
            """Read the breaker state and the event-set size after the successful probe.

            Used by: that same test. The probe must leave state closed and an empty event set.
            Changing this: lets a probe look successful while the old failure window is still stored.
            Test: `uv run pytest tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
            """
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
