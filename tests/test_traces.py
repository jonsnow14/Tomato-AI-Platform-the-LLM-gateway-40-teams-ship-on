"""Phase 5: async traces and the dashboard."""

from __future__ import annotations

import asyncio
import json
import os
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
from shared.breaker import breaker_key
from shared.keys import hash_key
from shared.migrate import apply_migrations
from shared.providers import load_providers
from shared.traces import DROPPED_KEY, enqueue_trace, inr_for, stream_name
from worker.consumer import consume_available as worker_consume

USAGE = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}
PROVIDERS = ("xai", "groq", "sarvam", "openai")


class _Handler(BaseHTTPRequestHandler):
    """Answer one chat completion with a short SSE stream or a JSON body.

    Used by: the mock_provider fixture.
    Changing this: changes the usage chunk the trace test compares with Postgres.
    Test: `uv run pytest tests/test_traces.py`.
    """

    def do_POST(self) -> None:
        """Return USAGE on a stream chunk or a JSON completion.

        Used by: BaseHTTPRequestHandler.
        Changing this: stores different token totals than the provider payload.
        Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
        """
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        model = str(body.get("model"))
        if body.get("stream"):
            first = {"id": "chatcmpl-stream", "model": model, "choices": [{"delta": {"content": "hi"}}]}
            final = {"id": "chatcmpl-stream", "model": model, "choices": [], "usage": USAGE}
            payload = f"data: {json.dumps(first)}\n\ndata: {json.dumps(final)}\n\ndata: [DONE]\n\n".encode()
            content_type = "text/event-stream"
        else:
            payload = json.dumps(
                {
                    "id": "chatcmpl-text",
                    "model": model,
                    "choices": [{"message": {"role": "assistant", "content": "hello"}}],
                    "usage": USAGE,
                }
            ).encode()
            content_type = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        """Swallow the stdlib server request log.

        Used by: BaseHTTPRequestHandler.
        Changing this: fills pytest output. It does not affect the response.
        Test: `uv run pytest tests/test_traces.py`.
        """
        return


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the database_url fixture.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_traces.py`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


@pytest.fixture()
def database_url() -> Iterator[str]:
    """Create tomato_p5_<id>, apply migrations, and drop the database afterwards.

    Used by: the stack fixture.
    Changing this: runs trace tests against the shared tomato database.
    Test: `uv run pytest tests/test_traces.py`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    name = "tomato_p5_" + uuid.uuid4().hex[:12]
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

    Used by: the stack fixture.
    Changing this: leaves a trace test calling a real vendor.
    Test: `uv run pytest tests/test_traces.py`.
    """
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
    """Point hooks and every vendor at the throwaway database, mock, and a private stream.

    Used by: the HTTP trace tests.
    Changing this: lets a test hit a real provider or insert into the shared traces stream.
    Test: `uv run pytest tests/test_traces.py`.
    """
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("TOMATO_EVAL_HOOKS", "1")
    monkeypatch.setenv("USD_INR", "84")
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "60")
    monkeypatch.setenv("TRACE_STREAM", "traces-test-" + uuid.uuid4().hex)
    for name in ("XAI", "GROQ", "SARVAM", "OPENAI"):
        monkeypatch.setenv(f"{name}_API_KEY", f"vendor-{name.lower()}")
        monkeypatch.setenv(f"{name}_BASE_URL", mock_provider)
    _clear_routing()
    return database_url


def _clear_routing() -> None:
    """Delete breaker and latency keys so a previous test cannot skip xAI.

    Used by: the stack fixture.
    Changing this: lets an open breaker change which provider the trace records. It does not
    flush Redis.
    Test: `uv run pytest tests/test_traces.py`.
    """

    async def clear() -> None:
        """Delete the routing keys and close the client.

        Used by: _clear_routing.
        Changing this: deletes team snapshots or budget keys.
        Test: `uv run pytest tests/test_traces.py`.
        """
        keys = ["quality:rank"]
        for name in PROVIDERS:
            keys.extend([breaker_key(name), f"breaker:{name}:events", f"breaker:{name}:probe", f"latency:{name}"])
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            await client.delete(*keys)
        finally:
            await client.aclose()

    asyncio.run(clear())


def _key(rpm: int = 60, budget_inr: str = "1000") -> str:
    """Mint a team key with the given rpm and budget.

    Used by: the HTTP trace tests.
    Changing this: leaves the test without a team row for the trace foreign key.
    Test: `uv run pytest tests/test_traces.py`.
    """
    created = TestClient(control_app).post("/api/eval/team", json={"rpm": rpm, "budget_inr": budget_inr})
    assert created.status_code == 200
    return str(created.json()["api_key"])


def _ids(api_key: str) -> tuple[str, str]:
    """Return team id and key id for a minted bearer key.

    Used by: the dashboard test, to match the trace row to the caller.
    Changing this: compares the dashboard with the wrong team.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute(
            "SELECT team_id::text, id::text FROM api_keys WHERE key_hash = %s",
            (hash_key(api_key),),
        ).fetchone()
    assert row is not None
    return str(row[0]), str(row[1])


def _post(api_key: str, body: dict[str, object]) -> tuple[int, str]:
    """POST one completion and return the status and the raw body.

    Used by: the HTTP trace tests.
    Changing this: hides whether the client received the completion before the worker ran.
    Test: `uv run pytest tests/test_traces.py`.
    """
    client = TestClient(gateway_app)
    headers = {"Authorization": f"Bearer {api_key}"}
    if body.get("stream"):
        with client.stream("POST", "/v1/chat/completions", headers=headers, json=body) as response:
            return response.status_code, response.read().decode()
    response = client.post("/v1/chat/completions", headers=headers, json=body)
    return response.status_code, response.text


def _count(team_id: str) -> int:
    """Count trace rows for one team.

    Used by: the dashboard test, before and after the worker runs.
    Changing this: hides a hot-path insert or a missed worker insert.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute("SELECT count(*) FROM traces WHERE team_id = %s", (team_id,)).fetchone()
    assert row is not None
    return int(row[0])


def _dashboard() -> dict[str, object]:
    """GET /dashboard and parse the JSON block.

    Used by: the dashboard test.
    Changing this: stops the test from seeing p50, spend, and the recent call.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    page = TestClient(control_app).get("/dashboard")
    assert page.status_code == 200
    marker = 'id="dashboard-data">'
    start = page.text.index(marker) + len(marker)
    end = page.text.index("</script>", start)
    loaded = json.loads(page.text[start:end])
    assert isinstance(loaded, dict)
    return loaded


def test_stream_lands_on_the_dashboard_without_a_hot_path_insert(stack: str) -> None:
    """Assert one stream writes one trace only after the worker runs, with provider token totals.

    Used by: pytest. Production code does not call it.
    Changing this: lets the gateway insert on the request path, or shows another team's tokens.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    api_key = _key()
    team_id, _key_id = _ids(api_key)
    started = time.perf_counter()
    status, body = _post(
        api_key,
        {"model": "auto", "messages": [{"role": "user", "content": "hi"}], "stream": True},
    )
    elapsed = time.perf_counter() - started
    assert status == 200
    assert "chatcmpl-stream" in body
    assert elapsed < 2
    assert _count(team_id) == 0

    async def pending() -> int:
        """Return how many events are waiting on the private trace stream.

        Used by: this test, before the worker insert.
        Changing this: hides an XADD that never happened.
        Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            return int(await client.xlen(stream_name()))
        finally:
            await client.aclose()

    assert asyncio.run(pending()) == 1
    assert asyncio.run(worker_consume()) == 1
    assert _count(team_id) == 1

    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute(
            """
            SELECT provider, requested_model, outbound_model, prompt_tokens, completion_tokens,
                   usage_source, status, cache_hit, inr, messages::text, error_type
            FROM traces WHERE team_id = %s
            """,
            (team_id,),
        ).fetchone()
    assert row is not None
    assert row[0] == "xai"
    assert row[1] == "auto"
    assert row[2] == "grok-4.7"
    assert row[3] == 11
    assert row[4] == 2
    assert row[5] == "provider"
    assert row[6] == "success"
    assert row[7] is False
    assert row[10] is None
    xai = next(provider for provider in load_providers() if provider.name == "xai")
    assert Decimal(row[8]) == Decimal(inr_for(xai, "grok-4.7", 11, 2))
    assert "hi" in str(row[9])
    assert api_key not in str(row[9])

    data = _dashboard()
    recent = [item for item in data["recent"] if isinstance(item, dict) and item.get("team_id") == team_id]
    assert len(recent) == 1
    assert recent[0]["prompt_tokens"] == 11
    assert recent[0]["completion_tokens"] == 2
    assert recent[0]["usage_source"] == "provider"
    assert recent[0]["provider"] == "xai"
    assert data["cache_hit_rate"] == 0.0
    assert data["error_rate"] == 0.0
    assert data["latency_p50_ms"] is not None
    assert data["latency_p95_ms"] is not None
    spend = [item for item in data["spend_by_team"] if isinstance(item, dict) and item.get("team_id") == team_id]
    assert len(spend) == 1
    assert Decimal(str(spend[0]["inr"])) == Decimal(row[8])

    broke = _key(10, "0")
    broke_team, _broke_key = _ids(broke)
    status, body = _post(broke, {"model": "auto", "messages": [{"role": "user", "content": "hi"}]})
    assert status == 429
    assert "budget_exceeded" in body
    assert _count(broke_team) == 0
    assert asyncio.run(worker_consume()) == 1
    data = _dashboard()
    assert data["error_rate"] == 0.5
    assert data["cache_hit_rate"] == 0.0


def test_a_slow_redis_does_not_hold_the_completion(stack: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Assert a stalled XADD still returns the completion and counts a dropped trace.

    Used by: pytest. Production code does not call it.
    Changing this: lets a slow Redis add seconds to the client response.
    Test: `uv run pytest tests/test_traces.py::test_a_slow_redis_does_not_hold_the_completion`.
    """

    async def slow(payload: dict[str, object]) -> None:
        """Sleep long enough that the enqueue budget must cancel the command.

        Used by: the monkeypatch of shared.traces._xadd.
        Changing this: lets the test pass while the gateway waits on Redis.
        Test: `uv run pytest tests/test_traces.py::test_a_slow_redis_does_not_hold_the_completion`.
        """
        await asyncio.sleep(2)

    async def dropped() -> int:
        """Read trace_enqueue_dropped.

        Used by: this test, before and after the stalled enqueue.
        Changing this: hides a drop that the gateway failed to count.
        Test: `uv run pytest tests/test_traces.py::test_a_slow_redis_does_not_hold_the_completion`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            return int(await client.get(DROPPED_KEY) or 0)
        finally:
            await client.aclose()

    monkeypatch.setattr("shared.traces._xadd", slow)
    before = asyncio.run(dropped())
    api_key = _key()
    started = time.perf_counter()
    status, body = _post(api_key, {"model": "auto", "messages": [{"role": "user", "content": "hi"}]})
    elapsed = time.perf_counter() - started
    assert status == 200
    assert "chatcmpl-text" in body
    assert elapsed < 0.5
    assert asyncio.run(dropped()) == before + 1
    team_id, _key_id = _ids(api_key)
    assert _count(team_id) == 0


def test_a_failed_insert_is_redelivered(stack: str, monkeypatch: pytest.MonkeyPatch) -> None:
    """Assert a crash before ack leaves the event pending and the next consume inserts it once.

    Used by: pytest. Production code does not call it.
    Changing this: acknowledges a batch that did not commit, so the dashboard misses the call.
    Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
    """
    api_key = _key()
    team_id, key_id = _ids(api_key)
    request_id = str(uuid.uuid4())

    async def send() -> None:
        """Enqueue one trace event for the minted team.

        Used by: this test.
        Changing this: gives the worker nothing to redeliver.
        Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
        """
        await enqueue_trace(
            {
                "request_id": request_id,
                "team_id": team_id,
                "key_id": key_id,
                "requested_model": "auto",
                "outbound_model": "grok-4.7",
                "policy": "best_quality",
                "provider": "xai",
                "fallback_from": None,
                "prompt_tokens": 11,
                "completion_tokens": 2,
                "inr": "0.01",
                "usage_source": "provider",
                "latency_ms": 4,
                "ttft_ms": 3,
                "cache_hit": False,
                "pii_redactions": 0,
                "breaker_bypassed": False,
                "status": "success",
                "error_type": None,
                "messages": [{"role": "user", "content": "hi"}],
            }
        )

    asyncio.run(send())
    calls = {"n": 0}
    real = worker_consume.__globals__["insert_events"]

    def fail_once(batch: list[tuple[str, dict[str, str]]]) -> list[str]:
        """Raise on the first insert, then insert for real.

        Used by: the monkeypatch of worker.consumer.insert_events.
        Changing this: acks the event before a row exists, or never inserts it.
        Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
        """
        calls["n"] += 1
        if calls["n"] == 1:
            raise psycopg.OperationalError("database down")
        return real(batch)

    monkeypatch.setattr("worker.consumer.insert_events", fail_once)
    with pytest.raises(psycopg.OperationalError):
        asyncio.run(worker_consume())
    assert _count(team_id) == 0
    assert asyncio.run(worker_consume()) == 1
    assert _count(team_id) == 1
    assert asyncio.run(worker_consume(block_ms=1)) == 0
    assert _count(team_id) == 1
