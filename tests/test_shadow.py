"""A shadow copy runs after the client response and is stored by the worker."""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
import uuid
from collections.abc import Iterator
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, urlunparse

import httpx
import psycopg
import pytest
import uvicorn
from fastapi import BackgroundTasks
from fastapi.responses import JSONResponse
from fastapi.testclient import TestClient
from psycopg import sql
from redis.asyncio import Redis

from gateway.app import app as gateway_app
from gateway.shadow import schedule_shadow
from shared.auth import TeamKey
from shared.breaker import breaker_key
from shared.budgets import budget_inr_key, budget_tokens_key, inflight_key, window_key
from shared.keys import generate_key, hash_key
from shared.migrate import apply_migrations
from worker.consumer import consume_available

SECRET = "shadow-secret-text"
SHADOW_MODEL = "openai/gpt-oss-20b"
PROVIDERS = ("xai", "groq", "sarvam", "openai")


class _Handler(BaseHTTPRequestHandler):
    """Return pong for the caller and a different body for the shadow model.

    Used by: the stack fixture.
    Changing this: puts the shadow text on the client model, so the absence check is meaningless.
    delay_s sleeps only the shadow model. seen records the model ids.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """

    delay_s = 0.0
    seen: list[str] = []

    def do_POST(self) -> None:
        """Answer one completion. The shadow model can sleep before the status line.

        Used by: BaseHTTPRequestHandler.
        Changing this: returns the shadow text for grok-4.7, which is the client model.
        Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
        """
        length = int(self.headers.get("Content-Length", "0") or "0")
        body = json.loads(self.rfile.read(length) or b"{}")
        model = str(body.get("model") or "")
        _Handler.seen.append(model)
        if model == SHADOW_MODEL and _Handler.delay_s:
            time.sleep(_Handler.delay_s)
        content = SECRET if model == SHADOW_MODEL else "pong"
        payload = json.dumps(
            {
                "id": "chatcmpl-shadow",
                "model": model,
                "choices": [{"message": {"role": "assistant", "content": content}}],
                "usage": {"prompt_tokens": 3, "completion_tokens": 2, "total_tokens": 5},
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
        Changing this: fills pytest output. It does not affect the response.
        Test: `uv run pytest tests/test_shadow.py`.
        """
        return


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the stack fixture.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


def _routing_keys() -> list[str]:
    """Return the breaker, latency, and quality keys the shadow tests clear.

    Used by: the stack fixture. It does not include team snapshots.
    Changing this: leaves an open breaker that skips xAI or Groq.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    keys = ["quality:rank"]
    for name in PROVIDERS:
        keys.extend([breaker_key(name), f"breaker:{name}:events", f"breaker:{name}:probe", f"latency:{name}"])
    return keys


def _redis_delete(*keys: str) -> None:
    """Delete the listed Redis keys.

    Used by: the stack fixture on teardown.
    Changing this: leaves the private trace stream or the team snapshot in Redis.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    if not keys:
        return

    async def delete() -> None:
        """Delete the keys and close the client.

        Used by: _redis_delete.
        Changing this: deletes a different key than the one the test created.
        Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            await client.delete(*keys)
        finally:
            await client.aclose()

    asyncio.run(delete())


@pytest.fixture()
def stack(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Point the gateway at a throwaway database, a mock, and a private trace stream.

    Used by: the shadow HTTP tests. Yields the plaintext team key.
    Changing this: lets a shadow row land in the shared tomato database, or calls a real vendor.
    The team shadow_model is openai/gpt-oss-20b. The Redis snapshot is not pre-written.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    name = "tomato_p10s_" + uuid.uuid4().hex[:12]
    admin = _with_database(base, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    url = _with_database(base, name)
    apply_migrations(url)
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    mock = f"http://127.0.0.1:{server.server_address[1]}/v1"
    stream = "traces-shadow-" + uuid.uuid4().hex
    team_id = str(uuid.uuid4())
    key_id = str(uuid.uuid4())
    plaintext = generate_key()
    with psycopg.connect(url) as conn:
        conn.execute(
            """
            INSERT INTO teams (
                id, name, rpm, budget_inr, budget_tokens, policy, shadow_model, budget_refill
            )
            VALUES (%s, 'shadow', 100000, 100000, 100000000, 'best_quality', %s, false)
            """,
            (team_id, SHADOW_MODEL),
        )
        conn.execute(
            """
            INSERT INTO api_keys (id, team_id, key_hash, rpm)
            VALUES (%s, %s, %s, 100000)
            """,
            (key_id, team_id, hash_key(plaintext)),
        )
        conn.commit()
    monkeypatch.setenv("DATABASE_URL", url)
    monkeypatch.setenv("USD_INR", "84")
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "60")
    monkeypatch.setenv("TRACE_STREAM", stream)
    monkeypatch.setenv("TRACE_CONSUMER", "shadow-" + uuid.uuid4().hex[:8])
    for provider in PROVIDERS:
        monkeypatch.setenv(f"{provider.upper()}_API_KEY", f"vendor-{provider}")
        monkeypatch.setenv(f"{provider.upper()}_BASE_URL", mock)
    _Handler.delay_s = 0.0
    _Handler.seen = []
    _redis_delete(*_routing_keys())
    try:
        yield plaintext
    finally:
        _Handler.delay_s = 0.0
        server.shutdown()
        thread.join(timeout=2)
        _redis_delete(
            stream,
            f"apikey:{hash_key(plaintext)}",
            budget_inr_key(team_id),
            budget_tokens_key(team_id),
            window_key(team_id),
            inflight_key(team_id),
            *_routing_keys(),
        )
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))


def _comparison() -> tuple[str, str, int] | None:
    """Return provider, shadow model, and output length for the one comparison row.

    Used by: the shadow HTTP tests, after the worker runs.
    Changing this: reads the client response instead of shadow_comparisons.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute(
            "SELECT provider, shadow_model, output_length FROM shadow_comparisons"
        ).fetchone()
    if row is None:
        return None
    return str(row[0]), str(row[1]), int(row[2])


def _body() -> dict[str, object]:
    """Return a tool-bearing completion so the gateway skips the cache.

    Used by: the shadow HTTP tests.
    Changing this: makes the request cache-eligible and can skip the mock.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    return {
        "model": "grok-4.7",
        "messages": [{"role": "user", "content": "ping"}],
        "tools": [{"type": "function", "function": {"name": "noop", "parameters": {"type": "object"}}}],
    }


def test_shadow_is_not_queued_for_an_error_or_a_blank_model() -> None:
    """Assert schedule_shadow queues nothing for a blank model or a 4xx response.

    Used by: pytest. Production code does not call it.
    Changing this: copies a failed response, or copies when the policy has no shadow model.
    A successful response with a model queues one task and does not run it here.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_is_not_queued_for_an_error_or_a_blank_model`.
    """
    blank = TeamKey(
        team_id=str(uuid.uuid4()),
        key_id=str(uuid.uuid4()),
        rpm=10,
        policy="best_quality",
        blocked_topics=(),
        budget_inr="1",
        budget_tokens=10,
        shadow_model="",
    )
    background = BackgroundTasks()
    schedule_shadow(background, blank, {"messages": []}, str(uuid.uuid4()), JSONResponse({}))
    assert background.tasks == []
    armed = TeamKey(
        team_id=blank.team_id,
        key_id=blank.key_id,
        rpm=10,
        policy="best_quality",
        blocked_topics=(),
        budget_inr="1",
        budget_tokens=10,
        shadow_model=SHADOW_MODEL,
    )
    schedule_shadow(
        background,
        armed,
        {"messages": []},
        str(uuid.uuid4()),
        JSONResponse({}, status_code=400),
    )
    assert background.tasks == []
    schedule_shadow(background, armed, {"messages": []}, str(uuid.uuid4()), JSONResponse({}))
    assert len(background.tasks) == 1


def test_shadow_copy_is_absent_from_the_client_body(stack: str) -> None:
    """Assert the client body is pong and the worker stores the shadow length.

    Used by: pytest. Production code does not call it. TestClient waits for background tasks,
    so this test does not prove the client was unblocked.
    Changing this: lets the shadow text reach the caller, or skips the comparison row.
    The shadow model is the Groq catalog id. The output length is the character length.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    response = TestClient(gateway_app).post(
        "/v1/chat/completions",
        json=_body(),
        headers={"Authorization": f"Bearer {stack}"},
    )
    assert response.status_code == 200
    assert SECRET not in response.text
    assert "pong" in response.text
    assert SHADOW_MODEL in _Handler.seen
    assert "grok-4.7" in _Handler.seen
    acked = asyncio.run(consume_available(50))
    assert acked >= 1
    row = _comparison()
    assert row == ("groq", SHADOW_MODEL, len(SECRET))


def test_shadow_copy_does_not_hold_the_client(stack: str) -> None:
    """Assert a slow shadow model does not delay the client response.

    Used by: pytest. Production code does not call it.
    Changing this: awaits the shadow HTTP call before the client response is returned.
    The mock sleeps 1.5 seconds only for the shadow model. The client limit is under 0.8 seconds.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_does_not_hold_the_client`.
    """
    _Handler.delay_s = 1.5
    _Handler.seen = []
    config = uvicorn.Config(gateway_app, host="127.0.0.1", port=0, log_level="warning", access_log=False)
    http_server = uvicorn.Server(config)

    def serve() -> None:
        """Run uvicorn until the test sets should_exit.

        Used by: the server thread in this test.
        Changing this: leaves the port closed, so the timing check cannot connect.
        Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_does_not_hold_the_client`.
        """
        http_server.run()

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    deadline = time.monotonic() + 5
    while not http_server.started and time.monotonic() < deadline:
        time.sleep(0.05)
    assert http_server.started
    sockets = http_server.servers[0].sockets
    assert sockets is not None
    origin = f"http://127.0.0.1:{sockets[0].getsockname()[1]}"
    try:
        started = time.perf_counter()
        response = httpx.post(
            origin + "/v1/chat/completions",
            json=_body(),
            headers={"Authorization": f"Bearer {stack}"},
            timeout=5,
        )
        elapsed = time.perf_counter() - started
        assert response.status_code == 200
        assert SECRET not in response.text
        assert "pong" in response.text
        assert elapsed < 0.8
        found = None
        until = time.monotonic() + 5
        while time.monotonic() < until:
            asyncio.run(consume_available(50))
            found = _comparison()
            if found is not None:
                break
            time.sleep(0.05)
        assert found == ("groq", SHADOW_MODEL, len(SECRET))
        assert SHADOW_MODEL in _Handler.seen
    finally:
        http_server.should_exit = True
        thread.join(timeout=5)
        _Handler.delay_s = 0.0


def test_streaming_shadow_is_stored_and_shown_in_admin(stack: str) -> None:
    """Assert a streaming request stores its shadow comparison and the admin page shows it.

    Used by: pytest.
    Changing this: hides streaming shadow results from the admin comparison report.
    Test: `uv run pytest tests/test_shadow.py::test_streaming_shadow_is_stored_and_shown_in_admin`.
    """
    from control.app import app as control_app

    body = _body()
    body["stream"] = True
    response = TestClient(gateway_app).post(
        "/v1/chat/completions",
        json=body,
        headers={"Authorization": f"Bearer {stack}"},
    )
    assert response.status_code == 200
    assert SECRET not in response.text
    assert SHADOW_MODEL in _Handler.seen
    asyncio.run(consume_available(50))
    assert _comparison() == ("groq", SHADOW_MODEL, len(SECRET))
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute("SELECT id::text FROM teams").fetchone()
    assert row is not None
    page = TestClient(control_app).get(f"/admin/teams/{row[0]}")
    assert page.status_code == 200
    assert "Shadow comparisons" in page.text
    assert SHADOW_MODEL in page.text
    assert SECRET not in page.text
