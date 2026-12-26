"""Phase 7: semantic cache hits, misses, and the dashboard hit rate."""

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
from redis.asyncio import Redis

from control.app import app as control_app
from gateway.app import app as gateway_app
from shared.auth import TeamKey, snapshot_redis_key
from shared.breaker import breaker_key
from shared.budgets import budget_inr_key, stored_milli
from shared.cache import (
    Neighbor,
    blocked_text,
    build_plan,
    decide,
    jaccard,
    lookup,
    vector_literal,
)
from shared.embed import DIM, hash_embed
from shared.keys import hash_key
from shared.migrate import apply_migrations
from worker.consumer import consume_available as worker_consume

USAGE = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}
PROVIDERS = ("xai", "groq", "sarvam", "openai")
_SEEN_LOCK = threading.Lock()


class _Handler(BaseHTTPRequestHandler):
    """Answer chat completions with pong, or a tool call when the user says use-tool.

    Used by: the mock_provider fixture. Cache tests count these calls.
    Changing this: makes a miss look like a hit, or stores a tool call as assistant text.
    The usage object is the provider total a hit must replay.
    Test: `uv run pytest tests/test_cache.py`.
    """

    seen: list[dict[str, object]] = []

    def do_POST(self) -> None:
        """Record the JSON body and return pong, or a tool call for use-tool.

        Used by: BaseHTTPRequestHandler.
        Changing this: hides a second provider call, so a miss looks like a hit.
        Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
        """
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        with _SEEN_LOCK:
            self.seen.append(body)
        user = ""
        messages = body.get("messages")
        if isinstance(messages, list):
            for message in messages:
                if isinstance(message, dict) and message.get("role") == "user":
                    user = str(message.get("content") or "")
        if user == "use-tool":
            choice: dict[str, object] = {
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "lookup", "arguments": "{}"},
                        }
                    ],
                },
                "finish_reason": "tool_calls",
            }
        else:
            choice = {
                "message": {"role": "assistant", "content": "pong"},
                "finish_reason": "stop",
            }
        payload = json.dumps(
            {
                "id": "chatcmpl-cache",
                "model": str(body.get("model")),
                "choices": [choice],
                "usage": USAGE,
            }
        ).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        """Swallow the stdlib server request log.

        Used by: BaseHTTPRequestHandler.
        Changing this: fills pytest output. It does not change the response.
        Test: `uv run pytest tests/test_cache.py`.
        """
        return


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the database_url fixture.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_cache.py`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


def _routing_keys() -> list[str]:
    """List quality:rank and the breaker and latency keys this file may delete.

    Used by: _clear_routing. quality:rank is deleted so a later gateway test still prefers xAI.
    Changing this: leaves a rank in Redis. Equal scores sort by name, so groq can pass xAI.
    Test: `uv run pytest tests/test_cache.py`.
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

    Used by: the stack fixture, before the test and again in teardown.
    Changing this: lets an open breaker skip xAI, or leaves quality:rank set for the next file.
    Test: `uv run pytest tests/test_cache.py`.
    """

    async def clear() -> None:
        """Delete the routing keys and close the client.

        Used by: _clear_routing.
        Changing this: deletes team snapshots or budget balances.
        Test: `uv run pytest tests/test_cache.py`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            await client.delete(*_routing_keys())
        finally:
            await client.aclose()

    asyncio.run(clear())


def _team(**overrides: object) -> TeamKey:
    """Build a team key for eligibility checks that do not need Postgres.

    Used by: the unit tests for phones, tools, and temperature.
    Changing this: turns cache off in a test that expects the default to be on.
    Test: `uv run pytest tests/test_cache.py::test_phone_and_placeholders_are_not_eligible`.
    """
    values: dict[str, object] = {
        "team_id": "team",
        "key_id": "key",
        "rpm": 10,
        "policy": "best_quality",
        "blocked_topics": (),
        "budget_inr": "10",
        "budget_tokens": 1000,
    }
    values.update(overrides)
    return TeamKey(
        team_id=str(values["team_id"]),
        key_id=str(values["key_id"]),
        rpm=int(values["rpm"]),  # type: ignore[arg-type]
        policy=str(values["policy"]),
        blocked_topics=(),
        budget_inr=str(values["budget_inr"]),
        budget_tokens=int(values["budget_tokens"]),  # type: ignore[arg-type]
        cache_enabled=bool(values.get("cache_enabled", True)),
    )


@pytest.fixture()
def database_url() -> Iterator[str]:
    """Create tomato_p7_<id>, apply migrations, and drop the database afterwards.

    Used by: the stack fixture.
    Changing this: runs cache tests against the shared tomato database.
    Test: `uv run pytest tests/test_cache.py`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    name = "tomato_p7_" + uuid.uuid4().hex[:12]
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
    Changing this: leaves a cache test calling a real vendor.
    Test: `uv run pytest tests/test_cache.py`.
    """
    _Handler.seen = []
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
def stack(database_url: str, mock_provider: str, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Point the throwaway database and every vendor at the mock. Clear ranks on the way out.

    Used by: the HTTP cache tests.
    Changing this: lets a test hit a real provider or leave quality:rank for a later file.
    The trace stream is private so a live worker does not insert these rows.
    Test: `uv run pytest tests/test_cache.py`.
    """
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("TOMATO_EVAL_HOOKS", "1")
    monkeypatch.setenv("USD_INR", "84")
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "60")
    monkeypatch.setenv("CACHE_EMBED", "hash")
    monkeypatch.setenv("TRACE_STREAM", "traces-test-" + uuid.uuid4().hex)
    for name in ("XAI", "GROQ", "SARVAM", "OPENAI"):
        monkeypatch.setenv(f"{name}_API_KEY", f"vendor-{name.lower()}")
        monkeypatch.setenv(f"{name}_BASE_URL", mock_provider)
    _clear_routing()
    try:
        yield database_url
    finally:
        _clear_routing()


def test_hash_embeddings_match_the_same_text() -> None:
    """Assert the test embedder is 384-dimensional, normalized, and stable for one string.

    Used by: pytest. Production code does not call it.
    Changing this: lets two different strings share a vector, or makes a repeat miss on cosine.
    Test: `uv run pytest tests/test_cache.py::test_hash_embeddings_match_the_same_text`.
    """
    first = hash_embed("Refund order 1001")
    again = hash_embed("Refund order 1001")
    other = hash_embed("Refund order 1002")
    assert len(first) == DIM
    assert first == again
    assert first != other
    assert abs(sum(value * value for value in first) - 1) < 1e-9


def test_jaccard_rejects_an_order_id() -> None:
    """Assert an order-id change fails Jaccard even when the neighbor similarity is 1.

    Used by: pytest. Production code does not call it.
    Changing this: lets "Refund order 1001" hit a stored "Refund order 1002".
    Test: `uv run pytest tests/test_cache.py::test_jaccard_rejects_an_order_id`.
    """
    assert jaccard("Refund order 1001", "Refund order 1002") == 0.5
    assert jaccard("Refund order 1001", "refund order 1001") == 1.0
    neighbor = Neighbor(
        user_text="Refund order 1001",
        answer="done",
        prompt_tokens=11,
        completion_tokens=2,
        inr="0.01",
        similarity=1.0,
    )
    assert decide([neighbor], "Refund order 1002", 0.97) is None
    hit = decide([neighbor], "Refund order 1001", 0.97)
    assert hit is not None
    assert hit.answer == "done"


def test_a_second_neighbor_with_a_different_answer_is_a_miss() -> None:
    """Assert two close neighbors with different answers are a miss, and the same answer hits.

    Used by: pytest. Production code does not call it.
    Changing this: serves one of two disagreeing answers, or rejects a second copy of the same text.
    Test: `uv run pytest tests/test_cache.py::test_a_second_neighbor_with_a_different_answer_is_a_miss`.
    """

    def row(answer: str, similarity: float) -> Neighbor:
        """Build one neighbor for the clash check.

        Used by: this test.
        Changing this: hides a disagreeing answer or drops it under the threshold.
        Test: `uv run pytest tests/test_cache.py::test_a_second_neighbor_with_a_different_answer_is_a_miss`.
        """
        return Neighbor("hello", answer, 11, 2, "0.01", similarity)

    assert decide([row("pong", 1.0), row("pang", 0.98)], "hello", 0.97) is None
    assert decide([row("pong", 1.0), row("pong", 0.99)], "hello", 0.97) is not None
    assert decide([row("pong", 1.0), row("pang", 0.5)], "hello", 0.97) is not None
    assert decide([row("pong", 0.96)], "hello", 0.97) is None


def test_phone_and_placeholders_are_not_eligible(monkeypatch: pytest.MonkeyPatch) -> None:
    """Assert a phone, a placeholder, tools, or a warm temperature never call the embedder.

    Used by: pytest. Production code does not call it.
    Changing this: embeds a redacted message or a tool turn and queries pgvector for it.
    Test: `uv run pytest tests/test_cache.py::test_phone_and_placeholders_are_not_eligible`.
    """

    def boom(_text: str) -> list[float]:
        """Fail the test if the embedder runs.

        Used by: the monkeypatch of shared.cache.embed_text.
        Changing this: hides an embed of a phone number.
        Test: `uv run pytest tests/test_cache.py::test_phone_and_placeholders_are_not_eligible`.
        """
        raise AssertionError("embedder called")

    monkeypatch.setattr("shared.cache.embed_text", boom)
    team = _team()
    blocked = (
        "Call 9876543210 now",
        "Call +91 9876543210 now",
        "Call 09876543210 now",
        "Reach [PHONE]",
        "Reach [PHONE_1]",
        "Reach [EMAIL]",
        "Reach [AADHAAR]",
        "Reach [PAN]",
    )
    for text in blocked:
        assert blocked_text(text)
        body = {"model": "auto", "messages": [{"role": "user", "content": text}]}
        assert build_plan(body, team, "auto") is None
    assert not blocked_text("Refund order 1001")
    tools = {
        "model": "auto",
        "messages": [{"role": "user", "content": "hi"}],
        "tools": [{"type": "function", "function": {"name": "lookup"}}],
    }
    warm = {"model": "auto", "messages": [{"role": "user", "content": "hi"}], "temperature": 0.7}
    cold = {"model": "auto", "messages": [{"role": "user", "content": "hi"}], "temperature": 0}
    assert build_plan(tools, team, "auto") is None
    assert build_plan(warm, team, "auto") is None
    assert build_plan(cold, _team(cache_enabled=False), "auto") is None
    # temperature 0 is eligible, so the patched embedder must not be reached by the cases above.
    plain = {"model": "auto", "messages": [{"role": "user", "content": "hi"}]}
    with pytest.raises(AssertionError):
        build_plan(plain, team, "auto")


def _key() -> str:
    """Mint a judge team key.

    Used by: the HTTP cache tests.
    Changing this: leaves those tests without a bearer token.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    created = TestClient(control_app).post("/api/eval/team", json={"rpm": 1000, "budget_inr": "1000"})
    assert created.status_code == 200
    return str(created.json()["api_key"])


def _post(api_key: str, body: dict[str, object]) -> tuple[int, dict[str, object]]:
    """POST one JSON completion and return the status and body.

    Used by: the HTTP cache tests.
    Changing this: hides a 200 from a hit or a 429 from a tiny budget.
    Test: `uv run pytest tests/test_cache.py`.
    """
    response = TestClient(gateway_app).post(
        "/v1/chat/completions",
        json=body,
        headers={"Authorization": f"Bearer {api_key}"},
    )
    payload = response.json()
    assert isinstance(payload, dict)
    return response.status_code, payload


def _body(text: str, **extra: object) -> dict[str, object]:
    """Build an auto completion body with one user message.

    Used by: the HTTP cache tests.
    Changing this: sends a different question than the one the test stored.
    Test: `uv run pytest tests/test_cache.py`.
    """
    payload: dict[str, object] = {"model": "auto", "messages": [{"role": "user", "content": text}]}
    payload.update(extra)
    return payload


def _team_id(api_key: str) -> str:
    """Return the team id for a plaintext key.

    Used by: the HTTP cache tests, to read that team's traces and cache rows.
    Changing this: reads another team's rows.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute(
            "SELECT team_id::text FROM api_keys WHERE key_hash = %s",
            (hash_key(api_key),),
        ).fetchone()
    assert row is not None
    return str(row[0])


def _cache_count(team_id: str | None = None) -> int:
    """Return how many cache rows exist, optionally for one team.

    Used by: the HTTP cache tests.
    Changing this: hides a stored phone or counts another team's row.
    Test: `uv run pytest tests/test_cache.py::test_a_phone_is_a_miss_on_both_calls_and_is_not_stored`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        if team_id is None:
            row = conn.execute("SELECT count(*) FROM cache_entries").fetchone()
        else:
            row = conn.execute(
                "SELECT count(*) FROM cache_entries WHERE team_id = %s",
                (team_id,),
            ).fetchone()
    assert row is not None
    return int(row[0])


def _traces(team_id: str) -> list[tuple[object, ...]]:
    """Return cache_hit, token totals, and inr for one team, oldest first.

    Used by: the hit test, to compare the replayed trace with the provider trace.
    Changing this: compares rows from another team or drops the rupee cost.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        return list(
            conn.execute(
                """
                SELECT cache_hit, prompt_tokens, completion_tokens, inr::text
                FROM traces
                WHERE team_id = %s
                ORDER BY created_at
                """,
                (team_id,),
            ).fetchall()
        )


def _drain() -> None:
    """Insert every pending trace on this test's private stream.

    Used by: tests that need the worker to finish before they count cache rows.
    Changing this: leaves a cache row unwritten, so a later read looks like a miss.
    Test: `uv run pytest tests/test_cache.py`.
    """
    while asyncio.run(worker_consume()):
        pass


def _dashboard() -> dict[str, object]:
    """Load the dashboard JSON embedded in the control page.

    Used by: the hit test.
    Changing this: reads a different page or ignores cache_hit_rate.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    page = TestClient(control_app).get("/dashboard")
    assert page.status_code == 200
    marker = 'id="dashboard-data">'
    start = page.text.index(marker) + len(marker)
    end = page.text.index("</script>", start)
    loaded = json.loads(page.text[start:end])
    assert isinstance(loaded, dict)
    return loaded


def test_same_team_hits_and_the_dashboard_shows_the_rate(stack: str) -> None:
    """Assert the second identical question is a hit, replays the stored usage, and moves the hit rate.

    Used by: pytest. Production code does not call it.
    Changing this: calls the provider again, or shows a hit rate of 0 after a real cache hit.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    del stack
    api_key = _key()
    team_id = _team_id(api_key)
    question = _body("Where is my refund?")
    status, first = _post(api_key, question)
    assert status == 200
    assert first["choices"][0]["message"]["content"] == "pong"  # type: ignore[index]
    assert len(_Handler.seen) == 1
    _drain()
    assert _cache_count(team_id) == 1

    status, second = _post(api_key, question)
    assert status == 200
    assert len(_Handler.seen) == 1
    assert second["choices"][0]["message"]["content"] == "pong"  # type: ignore[index]
    usage = second["usage"]
    assert isinstance(usage, dict)
    assert usage["prompt_tokens"] == 11
    assert usage["completion_tokens"] == 2
    _drain()
    assert _cache_count(team_id) == 1

    rows = _traces(team_id)
    assert len(rows) == 2
    assert rows[0][0] is False
    assert rows[1][0] is True
    assert rows[1][1] == rows[0][1] == 11
    assert rows[1][2] == rows[0][2] == 2
    assert Decimal(str(rows[1][3])) == Decimal(str(rows[0][3]))

    data = _dashboard()
    assert data["cache_hit_rate"] == 0.5
    spend = [item for item in data["spend_by_team"] if isinstance(item, dict) and item.get("team_id") == team_id]
    assert len(spend) == 1
    assert spend[0]["cache_hit_rate"] == 0.5


def test_a_hit_reserves_the_stored_cost(stack: str) -> None:
    """Assert a hit is served when the balance fits the stored cost and not the 512-token estimate.

    Used by: pytest. Production code does not call it.
    Changing this: rejects a repeated question with budget_exceeded after the real cost was stored.
    Test: `uv run pytest tests/test_cache.py::test_a_hit_reserves_the_stored_cost`.
    """
    del stack
    api_key = _key()
    team_id = _team_id(api_key)
    status, _body_json = _post(api_key, _body("Where is my refund?"))
    assert status == 200
    _drain()
    rows = _traces(team_id)
    assert len(rows) == 1

    async def shrink() -> None:
        """Set the remaining milli-rupees to the stored provider cost.

        Used by: this test, before the second call.
        Changing this: leaves the large eval budget in place, so an estimate-sized reserve still fits.
        Test: `uv run pytest tests/test_cache.py::test_a_hit_reserves_the_stored_cost`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            await client.set(budget_inr_key(team_id), str(stored_milli(str(rows[0][3]))))
        finally:
            await client.aclose()

    asyncio.run(shrink())
    before = len(_Handler.seen)
    status, replay = _post(api_key, _body("Where is my refund?"))
    assert status == 200
    assert replay["choices"][0]["message"]["content"] == "pong"  # type: ignore[index]
    assert len(_Handler.seen) == before


def test_another_team_misses(stack: str) -> None:
    """Assert the same question for a second team calls the provider.

    Used by: pytest. Production code does not call it.
    Changing this: lets two teams share one cache row.
    Test: `uv run pytest tests/test_cache.py::test_another_team_misses`.
    """
    del stack
    first = _key()
    second = _key()
    question = _body("Where is my refund?")
    assert _post(first, question)[0] == 200
    _drain()
    before = len(_Handler.seen)
    status, body = _post(second, question)
    assert status == 200
    assert body["choices"][0]["message"]["content"] == "pong"  # type: ignore[index]
    assert len(_Handler.seen) == before + 1
    _drain()
    rows = _traces(_team_id(second))
    assert len(rows) == 1
    assert rows[0][0] is False


def test_an_order_id_change_misses(stack: str) -> None:
    """Assert "Refund order 1002" does not hit a stored "Refund order 1001".

    Used by: pytest. Production code does not call it.
    Changing this: replays the answer for a different order id.
    Test: `uv run pytest tests/test_cache.py::test_an_order_id_change_misses`.
    """
    del stack
    api_key = _key()
    assert _post(api_key, _body("Refund order 1001"))[0] == 200
    _drain()
    before = len(_Handler.seen)
    status, _payload = _post(api_key, _body("Refund order 1002"))
    assert status == 200
    assert len(_Handler.seen) == before + 1


def test_lookup_rejects_a_close_order_id(stack: str) -> None:
    """Assert Jaccard rejects a row whose embedding matches and whose order id does not.

    Used by: pytest. Production code does not call it.
    Changing this: serves a neighbor that is cosine 1 when the stored order id differs.
    The row is inserted directly so the embedding is the query vector.
    Test: `uv run pytest tests/test_cache.py::test_lookup_rejects_a_close_order_id`.
    """
    del stack
    api_key = _key()
    team_id = _team_id(api_key)
    asked = _body("Refund order 1002")
    team = _team(team_id=team_id, key_id="key")
    plan = build_plan(asked, team, "auto")
    assert plan is not None
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute(
            """
            INSERT INTO cache_entries (
                id, request_id, team_id, embedding, user_text, answer,
                prompt_tokens, completion_tokens, inr,
                policy_key, system_hash, schema_hash, expires_at
            )
            VALUES (
                %s, %s, %s, %s::vector, %s, %s,
                11, 2, 0.01,
                %s, %s, %s, now() + interval '10 minutes'
            )
            """,
            (
                str(uuid.uuid4()),
                str(uuid.uuid4()),
                team_id,
                vector_literal(plan.embedding),
                "Refund order 1001",
                "done",
                plan.policy_key,
                plan.system_hash,
                plan.schema_hash,
            ),
        )
        conn.commit()
    assert lookup(plan) is None
    before = len(_Handler.seen)
    status, _payload = _post(api_key, asked)
    assert status == 200
    assert len(_Handler.seen) == before + 1


def test_a_phone_is_a_miss_on_both_calls_and_is_not_stored(stack: str) -> None:
    """Assert a phone, a placeholder, tools, and a warm temperature miss twice and store nothing.

    Used by: pytest. Production code does not call it.
    Changing this: stores a redacted message or skips the provider on the second call.
    Test: `uv run pytest tests/test_cache.py::test_a_phone_is_a_miss_on_both_calls_and_is_not_stored`.
    """
    del stack
    api_key = _key()
    cases = (
        _body("Call 9876543210 now"),
        _body("Reach me at [PHONE]"),
        _body("Reach me at [PHONE_1]"),
        _body("hi", tools=[{"type": "function", "function": {"name": "lookup"}}]),
        _body("hi", temperature=0.7),
    )
    for body in cases:
        _Handler.seen.clear()
        assert _post(api_key, body)[0] == 200
        _drain()
        assert _post(api_key, body)[0] == 200
        assert len(_Handler.seen) == 2
        _drain()
    assert _cache_count() == 0


def test_tools_are_not_stored(stack: str) -> None:
    """Assert a request that carries tools calls the provider on both tries.

    Used by: pytest. Production code does not call it.
    Changing this: replays a tool turn from the cache.
    Test: `uv run pytest tests/test_cache.py::test_tools_are_not_stored`.
    """
    del stack
    api_key = _key()
    body = _body("hi", tools=[{"type": "function", "function": {"name": "lookup"}}])
    assert _post(api_key, body)[0] == 200
    _drain()
    assert _post(api_key, body)[0] == 200
    assert len(_Handler.seen) == 2
    _drain()
    assert _cache_count() == 0


def test_a_tool_call_response_is_not_stored(stack: str) -> None:
    """Assert a finish_reason of tool_calls is not stored and the second call misses.

    Used by: pytest. Production code does not call it.
    Changing this: replays a tool call from the cache.
    Test: `uv run pytest tests/test_cache.py::test_a_tool_call_response_is_not_stored`.
    """
    del stack
    api_key = _key()
    body = _body("use-tool")
    assert _post(api_key, body)[0] == 200
    _drain()
    assert _post(api_key, body)[0] == 200
    assert len(_Handler.seen) == 2
    _drain()
    assert _cache_count() == 0


def test_a_stream_hit_replays_sse(stack: str) -> None:
    """Assert a streamed repeat is SSE with the stored answer and does not call the provider.

    Used by: pytest. Production code does not call it.
    Changing this: returns JSON for a stream hit, or calls the provider again.
    Test: `uv run pytest tests/test_cache.py::test_a_stream_hit_replays_sse`.
    """
    del stack
    api_key = _key()
    question = _body("Where is my refund?")
    assert _post(api_key, question)[0] == 200
    _drain()
    before = len(_Handler.seen)
    response = TestClient(gateway_app).post(
        "/v1/chat/completions",
        json={**question, "stream": True},
        headers={"Authorization": f"Bearer {api_key}"},
    )
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    text = response.text
    assert "pong" in text
    assert "data: [DONE]" in text
    assert '"prompt_tokens":11' in text
    assert len(_Handler.seen) == before


def test_a_team_with_cache_off_always_misses(stack: str) -> None:
    """Assert cache_enabled false skips the store and calls the provider twice.

    Used by: pytest. Production code does not call it.
    Changing this: caches a team that turned the cache off. The Redis snapshot is deleted so
    the next call reads the updated column.
    Test: `uv run pytest tests/test_cache.py::test_a_team_with_cache_off_always_misses`.
    """
    del stack
    api_key = _key()
    team_id = _team_id(api_key)
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute("UPDATE teams SET cache_enabled = false WHERE id = %s", (team_id,))
        conn.commit()

    async def drop_snapshot() -> None:
        """Delete the auth snapshot so the next call loads cache_enabled from Postgres.

        Used by: this test.
        Changing this: leaves the Redis copy with cache on.
        Test: `uv run pytest tests/test_cache.py::test_a_team_with_cache_off_always_misses`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            await client.delete(snapshot_redis_key(hash_key(api_key)))
        finally:
            await client.aclose()

    asyncio.run(drop_snapshot())
    question = _body("Where is my refund?")
    assert _post(api_key, question)[0] == 200
    _drain()
    assert _post(api_key, question)[0] == 200
    assert len(_Handler.seen) == 2
    _drain()
    assert _cache_count(team_id) == 0
