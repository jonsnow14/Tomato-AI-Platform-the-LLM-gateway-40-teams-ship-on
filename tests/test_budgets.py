"""Phase 3: RPM, budget holds, and provider usage reconcile."""

from __future__ import annotations

import asyncio
import json
import os
import socket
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
from redis.asyncio import Redis

from control.app import app as control_app
from gateway.app import app as gateway_app
from shared.auth import TeamKey, read_snapshot
from shared.budgets import (
    apply_usage,
    budget_inr_key,
    cap_milli,
    count_input_tokens,
    inflight_key,
    milli_rupees,
    output_cap,
    reserve,
    reserve_cost,
)
from shared.keys import hash_key
from shared.migrate import apply_migrations
from shared.providers import ModelSpec, Provider, load_providers
from shared.routing import usd_inr
from shared.usage import read_usage

USAGE = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}
BODY = {"model": "auto", "messages": [{"role": "user", "content": "hi"}], "max_tokens": 16}


class _Handler(BaseHTTPRequestHandler):
    """Record each POST and answer 200, a scripted status, or a short SSE stream.

    Used by: the mock_provider fixture in this file.
    Changing this: hides whether a 429 skipped the provider or whether max_tokens was copied.
    Test: `uv run pytest tests/test_budgets.py`.
    """

    calls: list[dict[str, object]] = []
    script: list[dict[str, object]] = []

    def do_POST(self) -> None:
        """Record the JSON body and return the next scripted response, or a 200 completion.

        Used by: BaseHTTPRequestHandler on each mock POST.
        Changing this: changes the usage object and status the budget tests read.
        Test: `uv run pytest tests/test_budgets.py`.
        """
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        _Handler.calls.append({"authorization": self.headers.get("Authorization"), "body": body})
        spec = _Handler.script.pop(0) if _Handler.script else {}
        status = int(spec.get("status", 200))
        if status >= 400:
            payload = json.dumps(spec.get("json") or {"error": {"message": "bad"}}).encode()
            content_type = "application/json"
        elif body.get("stream"):
            payload = _sse(str(body.get("model")))
            content_type = "text/event-stream"
        else:
            payload = json.dumps(_ok(str(body.get("model")))).encode()
            content_type = "application/json"
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        """Swallow the stdlib server request log.

        Used by: BaseHTTPRequestHandler.
        Changing this: fills pytest output. It does not affect the response.
        Test: `uv run pytest tests/test_budgets.py`.
        """
        return


def _ok(model: str) -> dict[str, object]:
    """Build a non-stream completion that echoes the model and includes USAGE.

    Used by: _Handler.do_POST for a 200 that is not a stream.
    Changing this: changes the usage object stored after a budgeted completion.
    Test: `uv run pytest tests/test_budgets.py::test_stream_stores_provider_usage`.
    """
    return {
        "id": "chatcmpl-text",
        "model": model,
        "choices": [{"message": {"role": "assistant", "content": "hello"}}],
        "usage": USAGE,
    }


def _sse(model: str) -> bytes:
    """Build a two-event SSE body with USAGE on the second event.

    Used by: _Handler.do_POST when the outbound body sets stream.
    Changing this: changes the usage chunk the stream budget test compares with Redis.
    Test: `uv run pytest tests/test_budgets.py::test_stream_stores_provider_usage`.
    """
    first = {"id": "chatcmpl-stream", "model": model, "choices": [{"delta": {"content": "hi"}}]}
    final = {"id": "chatcmpl-stream", "model": model, "choices": [], "usage": USAGE}
    return f"data: {json.dumps(first)}\n\ndata: {json.dumps(final)}\n\ndata: [DONE]\n\n".encode()


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the database_url fixture.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_budgets.py`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


def _sarvam() -> Provider:
    """Return one Sarvam provider with the catalog prices, for estimates that skip env keys.

    Used by: the price test and the refill tests.
    Changing this: changes the milli-rupee figure those tests reserve.
    Test: `uv run pytest tests/test_budgets.py::test_prices_and_token_count`.
    """
    return Provider(
        "sarvam",
        "http://example",
        "k",
        (ModelSpec("sarvam-105b", "10", "25", "inr"),),
        (
            ("cheapest", "sarvam-105b"),
            ("fastest", "sarvam-105b"),
            ("best_quality", "sarvam-105b"),
        ),
        60,
    )


def _team(milli: int, *, refill: bool, rpm: int = 10, tokens: int = 1_000_000) -> TeamKey:
    """Build a team key whose rupee cap is exactly milli milli-rupees.

    Used by: the refill tests, which call reserve directly.
    Changing this: changes the cap the reserve script writes on first sight of the team.
    Test: `uv run pytest tests/test_budgets.py::test_eval_budget_does_not_refill`.
    """
    return TeamKey(
        team_id=uuid.uuid4().hex,
        key_id=uuid.uuid4().hex,
        rpm=rpm,
        policy="best_quality",
        blocked_topics=(),
        budget_inr=str(Decimal(milli) / Decimal(1000)),
        budget_tokens=tokens,
        budget_refill=refill,
    )


@pytest.fixture()
def database_url() -> Iterator[str]:
    """Create tomato_p3_<id>, apply migrations, and drop the database afterwards.

    Used by: the stack fixture.
    Changing this: runs budget tests against the shared tomato database.
    Test: `uv run pytest tests/test_budgets.py`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    name = "tomato_p3_" + uuid.uuid4().hex[:12]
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
    """Start the mock provider and yield its /v1 base URL.

    Used by: the stack fixture and the hold-expiry test.
    Changing this: leaves a budget test calling a real vendor.
    Test: `uv run pytest tests/test_budgets.py`.
    """
    _Handler.calls = []
    _Handler.script = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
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
    """Point hooks and every vendor at the throwaway database and the mock.

    Used by: the HTTP budget tests.
    Changing this: lets a test hit a real provider or run with hooks off.
    Test: `uv run pytest tests/test_budgets.py`.
    """
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("TOMATO_EVAL_HOOKS", "1")
    monkeypatch.setenv("USD_INR", "84")
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "60")
    for name in ("XAI", "GROQ", "SARVAM", "OPENAI"):
        monkeypatch.setenv(f"{name}_API_KEY", f"vendor-{name.lower()}")
        monkeypatch.setenv(f"{name}_BASE_URL", mock_provider)
    return mock_provider


def _key(rpm: int, budget_inr: str) -> str:
    """Mint a team key with the given rpm and budget_inr.

    Used by: the HTTP budget tests.
    Changing this: leaves the test on the default cap, so a tiny budget never returns 429.
    Test: `uv run pytest tests/test_budgets.py::test_tiny_rpm_and_budget_return_429`.
    """
    created = TestClient(control_app).post(
        "/api/eval/team",
        json={"rpm": rpm, "budget_inr": budget_inr},
    )
    assert created.status_code == 200
    assert set(created.json()) == {"api_key"}
    return str(created.json()["api_key"])


def _post(api_key: str, body: dict[str, object]) -> tuple[int, object, object]:
    """POST one completion and return status, JSON or text, and headers.

    Used by: the HTTP budget tests.
    Changing this: stops the tests from seeing the 429 body or the Retry-After header.
    Test: `uv run pytest tests/test_budgets.py`.
    """
    client = TestClient(gateway_app)
    headers = {"Authorization": f"Bearer {api_key}"}
    if body.get("stream"):
        with client.stream("POST", "/v1/chat/completions", headers=headers, json=body) as response:
            return response.status_code, response.read().decode(), response.headers
    response = client.post("/v1/chat/completions", headers=headers, json=body)
    return response.status_code, response.json(), response.headers


def test_prices_and_token_count() -> None:
    """Assert the local token count, the output cap, and the Sarvam milli-rupee ceil.

    Used by: pytest. Production code does not call it.
    Changing this: lets a price or token-count change reserve a different hold.
    Test: `uv run pytest tests/test_budgets.py::test_prices_and_token_count`.
    """
    assert count_input_tokens({"messages": [{"role": "user", "content": "hi"}]}) == 2
    assert output_cap({}) == 512
    assert output_cap({"max_tokens": 16}) == 16
    assert output_cap({"max_tokens": 0}) == 512
    assert cap_milli("0.001") == 1
    assert cap_milli("1.50") == 1500
    spec = ModelSpec("sarvam-105b", "10", "25", "inr")
    assert milli_rupees(2, 16, spec, Decimal("84")) == 1
    milli, tokens, cap = reserve_cost(BODY, [_sarvam()], "auto", "best_quality", Decimal("84"))
    assert (milli, tokens, cap) == (1, 18, 16)


def test_tiny_rpm_and_budget_return_429(stack: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Assert rpm 1 and budget 0 return the matching 429s and do not call a provider twice or at all.

    Used by: pytest. Production code does not call it.
    Changing this: lets a tiny cap call a vendor or return the wrong error type.
    Test: `uv run pytest tests/test_budgets.py::test_tiny_rpm_and_budget_return_429`.
    """
    clock = {"now": 1_700_000_000_000}
    monkeypatch.setattr("shared.budgets.now_ms", lambda: clock["now"])
    limited = _key(1, "1000")
    status, body, headers = _post(limited, {"model": "auto", "messages": [{"role": "user", "content": "hi"}]})
    assert status == 200
    assert isinstance(body, dict)
    assert len(_Handler.calls) == 1
    status, body, headers = _post(limited, {"model": "auto", "messages": [{"role": "user", "content": "hi"}]})
    assert status == 429
    assert isinstance(body, dict)
    assert body["error"]["type"] == "rate_limit_exceeded"
    assert body["error"]["code"] == "rate_limit_exceeded"
    assert headers["retry-after"] == "60"
    assert len(_Handler.calls) == 1
    clock["now"] += 60_001
    status, _body, _headers = _post(limited, {"model": "auto", "messages": [{"role": "user", "content": "hi"}]})
    assert status == 200
    assert len(_Handler.calls) == 2

    _Handler.calls = []
    broke = _key(10, "0")
    status, body, _headers = _post(broke, BODY)
    assert status == 429
    assert isinstance(body, dict)
    assert body["error"] == {
        "message": "Team budget exceeded",
        "type": "budget_exceeded",
        "code": "budget_exceeded",
    }
    assert _Handler.calls == []


def test_stream_stores_provider_usage(stack: str) -> None:
    """Assert a normal stream stores the provider usage and copies the output cap into max_tokens.

    Used by: pytest. Production code does not call it.
    Changing this: lets the stored totals drift from the provider usage chunk.
    Test: `uv run pytest tests/test_budgets.py::test_stream_stores_provider_usage`.
    """
    api_key = _key(10, "1000")
    body = {"model": "grok-4.7", "stream": True, "messages": [{"role": "user", "content": "hi"}]}
    status, raw, _headers = _post(api_key, body)
    assert status == 200
    assert isinstance(raw, str)
    assert "chatcmpl-stream" in raw
    stored = asyncio.run(read_usage("chatcmpl-stream"))
    assert stored is not None
    assert stored["usage"] == USAGE
    assert stored["usage_source"] == "provider"
    assert stored["prompt_tokens"] == USAGE["prompt_tokens"]
    assert stored["completion_tokens"] == USAGE["completion_tokens"]
    assert _Handler.calls[-1]["body"]["max_tokens"] == 512  # type: ignore[index]
    assert _Handler.calls[-1]["body"]["stream_options"]["include_usage"] is True  # type: ignore[index]


def test_client_error_releases_the_hold(stack: str) -> None:
    """Assert a non-model 400 releases the one-slot hold so the next call can succeed.

    Used by: pytest. Production code does not call it.
    Changing this: leaves the hold after a 400 and turns the next fitting call into a budget 429.
    Test: `uv run pytest tests/test_budgets.py::test_client_error_releases_the_hold`.
    """
    milli, _tokens, _cap = reserve_cost(
        BODY,
        [provider for provider in load_providers() if provider.api_key],
        "auto",
        "best_quality",
        usd_inr(),
    )
    api_key = _key(10, str(Decimal(milli) / Decimal(1000)))
    _Handler.script = [
        {"status": 400, "json": {"error": {"message": "bad", "type": "invalid_request_error", "code": "invalid"}}}
    ]
    status, body, _headers = _post(api_key, BODY)
    assert status == 400
    assert isinstance(body, dict)
    assert body["error"]["code"] == "invalid"
    status, body, _headers = _post(api_key, BODY)
    assert status == 200
    assert isinstance(body, dict)


def test_a_dead_request_holds_budget_until_expiry(
    stack: str,
    mock_provider: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Assert a 1 second deadline leaves a hold, blocks the next reserve, and frees it after expiry.

    Used by: pytest. Production code does not call it.
    Changing this: debits a dead request or lets a second call through while the hold is live.
    Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """
    clock = {"now": 1_700_000_000_000}
    monkeypatch.setattr("shared.budgets.now_ms", lambda: clock["now"])
    monkeypatch.setenv("REQUEST_DEADLINE_S", "1")
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "0.4")

    async def sleep(_seconds: float) -> None:
        """Skip retry backoff so the deadline test waits only on the socket timeout.

        Used by: this test, patched over gateway.chat._sleep.
        Changing this: adds the 200 ms and 800 ms backoff to a test that already waits on a timeout.
        Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
        """
        return None

    monkeypatch.setattr("gateway.chat._sleep", sleep)
    for name in ("XAI", "GROQ", "OPENAI"):
        monkeypatch.setenv(f"{name}_API_KEY", "")
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind(("127.0.0.1", 0))
    sock.listen(8)
    monkeypatch.setenv("SARVAM_BASE_URL", f"http://127.0.0.1:{sock.getsockname()[1]}/v1")
    monkeypatch.setenv("SARVAM_API_KEY", "vendor-sarvam")
    try:
        sarvam = next(provider for provider in load_providers() if provider.name == "sarvam")
        milli, _tokens, _cap = reserve_cost(BODY, [sarvam], "auto", "best_quality", usd_inr())
        api_key = _key(10, str(Decimal(milli) / Decimal(1000)))
        snapshot = asyncio.run(read_snapshot(hash_key(api_key)))
        assert snapshot is not None
        team_id = str(snapshot["team_id"])
        status, body, _headers = _post(api_key, BODY)
        assert status == 503
        assert isinstance(body, dict)
        assert body["error"]["code"] == "providers_unavailable"

        async def held(client: Redis) -> tuple[int, str | None]:
            """Return the inflight count and the remaining milli-rupees.

            Used by: this test, before and after the hold expires.
            Changing this: hides whether the dead request kept its hold.
            Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
            """
            count = int(await client.zcard(inflight_key(team_id)))
            balance = await client.get(budget_inr_key(team_id))
            return count, None if balance is None else str(balance)

        count, balance = asyncio.run(_run(held))
        assert count == 1
        assert balance == str(milli)
        assert _Handler.calls == []

        status, body, _headers = _post(api_key, BODY)
        assert status == 429
        assert isinstance(body, dict)
        assert body["error"]["type"] == "budget_exceeded"
        assert _Handler.calls == []

        clock["now"] += 1_000 + 30_000 + 1
        monkeypatch.setenv("SARVAM_BASE_URL", mock_provider)
        status, body, _headers = _post(api_key, BODY)
        assert status == 200
        assert isinstance(body, dict)
        assert _Handler.calls[-1]["body"]["max_tokens"] == 16  # type: ignore[index]
        count, balance = asyncio.run(_run(held))
        assert count == 0
        assert balance == "0"
    finally:
        sock.close()


def test_eval_budget_does_not_refill(monkeypatch: pytest.MonkeyPatch) -> None:
    """Assert an eval team stays empty after the 24 hour window.

    Used by: pytest. Production code does not call it.
    Changing this: refills a judge budget that the tests are supposed to exhaust.
    Test: `uv run pytest tests/test_budgets.py::test_eval_budget_does_not_refill`.
    """
    if not os.environ.get("REDIS_URL"):
        pytest.skip("REDIS_URL is not set")
    clock = {"now": 1_700_000_000_000}
    monkeypatch.setattr("shared.budgets.now_ms", lambda: clock["now"])
    team = _team(1, refill=False, tokens=100)
    decision = asyncio.run(reserve(team, BODY, [_sarvam()], "auto", 1))
    assert decision.hold is not None
    asyncio.run(apply_usage(decision.hold, _sarvam(), "sarvam-105b", None, ""))
    clock["now"] += 86_400_000
    again = asyncio.run(reserve(team, BODY, [_sarvam()], "auto", 1))
    assert again.kind == "budget"


def test_admin_budget_refills_after_a_day(monkeypatch: pytest.MonkeyPatch) -> None:
    """Assert a refill team gets its cap back when window_start is 24 hours old.

    Used by: pytest. Production code does not call it. The admin UI does not exist yet.
    Changing this: stops the reserve script from restoring an admin cap.
    Test: `uv run pytest tests/test_budgets.py::test_admin_budget_refills_after_a_day`.
    """
    if not os.environ.get("REDIS_URL"):
        pytest.skip("REDIS_URL is not set")
    clock = {"now": 1_700_000_000_000}
    monkeypatch.setattr("shared.budgets.now_ms", lambda: clock["now"])
    team = _team(1, refill=True, tokens=100)
    decision = asyncio.run(reserve(team, BODY, [_sarvam()], "auto", 1))
    assert decision.hold is not None
    asyncio.run(apply_usage(decision.hold, _sarvam(), "sarvam-105b", None, ""))
    clock["now"] += 86_400_000
    again = asyncio.run(reserve(team, BODY, [_sarvam()], "auto", 1))
    assert again.kind == "ok"
    assert again.hold is not None


def _run(callback: object) -> object:
    """Run one async Redis callback on a short-lived loop.

    Used by: test_a_dead_request_holds_budget_until_expiry.
    Changing this: leaks a Redis client or hides the callback result.
    Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """

    async def run() -> object:
        """Open Redis, await the callback, and close the client.

        Used by: _run, which starts this coroutine on a new event loop.
        Changing this: skips the close, so the test process leaks connections.
        Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            return await callback(client)  # type: ignore[operator]
        finally:
            await client.aclose()

    return run()
