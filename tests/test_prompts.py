"""Phase 6: prompt versions, promote without a restart, and eval comparisons."""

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
from eval_runner.runner import RUNNER_BUDGET_TOKENS, RUNNER_NAME, execute_run, quality_score
from gateway.app import app as gateway_app
from shared.auth import snapshot_redis_key
from shared.breaker import breaker_key
from shared.keys import hash_key
from shared.migrate import apply_migrations
from shared.prompts import render_template

USAGE = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}
PROVIDERS = ("xai", "groq", "sarvam", "openai")
_SEEN_LOCK = threading.Lock()


class _Handler(BaseHTTPRequestHandler):
    """Answer chat completions with pong, or yes when the system text asks for yes or no.

    Used by: the mock_provider fixture. The eval tests read the recorded request bodies.
    Changing this: hides the rendered system message or returns a different answer than the
    case expected. A judge prompt is detected by the words yes or no.
    Test: `uv run pytest tests/test_prompts.py`.
    """

    seen: list[dict[str, object]] = []

    def do_POST(self) -> None:
        """Record the JSON body and return a short completion. Do not call a vendor.

        Used by: BaseHTTPRequestHandler.
        Changing this: stops the promote test from seeing the system message, or makes the
        exact-match score miss. The prompt field must not appear in this body.
        Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
        """
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        with _SEEN_LOCK:
            self.seen.append(body)
        system = ""
        messages = body.get("messages")
        if isinstance(messages, list):
            for message in messages:
                if isinstance(message, dict) and message.get("role") == "system":
                    system = str(message.get("content") or "")
                    break
        answer = "yes" if "yes or no" in system.lower() else "pong"
        model = str(body.get("model"))
        payload = json.dumps(
            {
                "id": "chatcmpl-prompt",
                "model": model,
                "choices": [{"message": {"role": "assistant", "content": answer}}],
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
        Test: `uv run pytest tests/test_prompts.py`.
        """
        return


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the database_url fixture.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_prompts.py`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


def _routing_keys() -> list[str]:
    """List quality:rank and the breaker and latency keys this file may delete.

    Used by: _clear_routing. quality:rank is deleted so a finished eval cannot change
    best_quality for later gateway contract tests.
    Changing this: leaves a rank in Redis. Equal scores sort by name, so groq can pass xAI.
    Test: `uv run pytest tests/test_prompts.py`.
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
    Test: `uv run pytest tests/test_prompts.py`.
    """

    async def clear() -> None:
        """Delete the routing keys and close the client.

        Used by: _clear_routing.
        Changing this: deletes team snapshots or the eval runner key.
        Test: `uv run pytest tests/test_prompts.py`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            await client.delete(*_routing_keys())
        finally:
            await client.aclose()

    asyncio.run(clear())


@pytest.fixture()
def database_url() -> Iterator[str]:
    """Create tomato_p6_<id>, apply migrations, and drop the database afterwards.

    Used by: the stack fixture.
    Changing this: runs prompt tests against the shared tomato database.
    Test: `uv run pytest tests/test_prompts.py`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    name = "tomato_p6_" + uuid.uuid4().hex[:12]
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
    Changing this: leaves a prompt test calling a real vendor.
    Test: `uv run pytest tests/test_prompts.py`.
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

    Used by: the HTTP prompt tests.
    Changing this: lets a test hit a real provider or leave quality:rank for a later file.
    The trace stream is private so a live worker does not insert these rows.
    Test: `uv run pytest tests/test_prompts.py`.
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
    try:
        yield database_url
    finally:
        _clear_routing()


def test_render_keeps_unknown_placeholders() -> None:
    """Assert missing placeholders stay, and present values become text.

    Used by: pytest. Production code does not call it.
    Changing this: lets a renamed placeholder disappear from the system message.
    Test: `uv run pytest tests/test_prompts.py::test_render_keeps_unknown_placeholders`.
    """
    assert render_template("Hi {{ word }} {{missing}}", {"word": "pong"}) == "Hi pong {{missing}}"
    assert render_template("{{flag}} {{empty}}", {"flag": True, "empty": None}) == "true "


def test_quality_score_prefers_accuracy_then_latency() -> None:
    """Assert a higher accuracy outranks a faster wrong answer, and lower latency wins a tie.

    Used by: pytest. Production code does not call it.
    Changing this: lets latency move a provider ahead of a more accurate one.
    Test: `uv run pytest tests/test_prompts.py::test_quality_score_prefers_accuracy_then_latency`.
    """
    accurate = quality_score(Decimal("1"), Decimal("5000"))
    fast_wrong = quality_score(Decimal("0.5"), Decimal("1"))
    quicker = quality_score(Decimal("1"), Decimal("10"))
    slower = quality_score(Decimal("1"), Decimal("20"))
    assert accurate > fast_wrong
    assert quicker > slower


def _key() -> str:
    """Mint a judge team key. The eval runner does not use this key.

    Used by: the gateway prompt tests.
    Changing this: leaves those tests without a bearer token. The runner team is separate.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    created = TestClient(control_app).post("/api/eval/team", json={"rpm": 1000, "budget_inr": "1000"})
    assert created.status_code == 200
    return str(created.json()["api_key"])


def _complete(api_key: str, body: dict[str, object], header: str | None = None) -> tuple[int, dict[str, object]]:
    """POST one completion and return the status and JSON body.

    Used by: the gateway prompt tests.
    Changing this: hides a 400 from a missing prompt or skips the prompt header.
    Test: `uv run pytest tests/test_prompts.py`.
    """
    headers = {"Authorization": f"Bearer {api_key}"}
    if header is not None:
        headers["X-Tomato-Prompt"] = header
    response = TestClient(gateway_app).post("/v1/chat/completions", json=body, headers=headers)
    payload = response.json()
    assert isinstance(payload, dict)
    return response.status_code, payload


def _variables(word: str = "pong") -> dict[str, object]:
    """Build a client body that carries variables and does not name a prompt.

    Used by: tests that set the prompt with X-Tomato-Prompt.
    Changing this: sends the variables in the user text instead of the template.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    return {
        "model": "grok-4.7",
        "messages": [{"role": "user", "content": "hi"}],
        "prompt": {"variables": {"word": word}},
    }


def _system_messages() -> list[str]:
    """Return the system text of each request the mock has seen.

    Used by: the promote and eval tests.
    Changing this: reads a user message as the rendered template.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    texts: list[str] = []
    for body in _Handler.seen:
        messages = body.get("messages")
        if not isinstance(messages, list):
            continue
        for message in messages:
            if isinstance(message, dict) and message.get("role") == "system":
                texts.append(str(message.get("content")))
    return texts


def test_promote_is_visible_without_a_restart(stack: str) -> None:
    """Assert a draft is addressable, promote flips the next active call, and the prompt field is not forwarded.

    Used by: pytest. Production code does not call it.
    Changing this: lets promote require a process restart, or sends the prompt object to the vendor.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    del stack
    control = TestClient(control_app)
    created = control.post(
        "/api/prompts",
        json={
            "name": "refund",
            "template": "version-one {{word}} {{unknown}}",
            "status": "active",
            "response_schema": {"type": "object"},
        },
    )
    assert created.status_code == 200
    assert created.json() == {"name": "refund", "version": 1, "status": "active"}
    drafted = control.post(
        "/api/prompts/refund/versions",
        json={"template": "version-two {{word}} {{unknown}}"},
    )
    assert drafted.status_code == 200
    assert drafted.json()["version"] == 2
    assert drafted.json()["status"] == "draft"
    api_key = _key()
    _Handler.seen.clear()
    status, _payload = _complete(api_key, _variables(), "refund@2")
    assert status == 200
    status, _payload = _complete(api_key, _variables(), "refund@active")
    assert status == 200
    named = {
        "model": "grok-4.7",
        "messages": [{"role": "user", "content": "hi"}],
        "prompt": {"name": "refund", "variables": {"word": "pong"}},
    }
    status, _payload = _complete(api_key, named, None)
    assert status == 200
    assert _system_messages() == [
        "version-two pong {{unknown}}",
        "version-one pong {{unknown}}",
        "version-one pong {{unknown}}",
    ]
    assert all("prompt" not in body for body in _Handler.seen)
    promoted = control.post("/api/prompts/refund/promote", json={"version": 2})
    assert promoted.status_code == 200
    assert promoted.json()["active"] == 2
    _Handler.seen.clear()
    status, _payload = _complete(api_key, _variables(), "refund@active")
    assert status == 200
    assert _system_messages() == ["version-two pong {{unknown}}"]
    fetched = control.get("/api/prompts/refund")
    assert fetched.status_code == 200
    body = fetched.json()
    assert body["active"] == 2
    assert body["versions"][0]["response_schema"] == {"type": "object"}
    assert [item["status"] for item in body["versions"]] == ["draft", "active"]


def test_missing_prompt_is_rejected_before_a_provider(stack: str) -> None:
    """Assert a missing or malformed prompt is 400 and the mock sees no request.

    Used by: pytest. Production code does not call it.
    Changing this: calls a provider when the prompt name does not exist.
    Test: `uv run pytest tests/test_prompts.py::test_missing_prompt_is_rejected_before_a_provider`.
    """
    del stack
    api_key = _key()
    _Handler.seen.clear()
    status, payload = _complete(api_key, _variables(), "missing@active")
    assert status == 400
    assert payload["error"]["code"] == "prompt_not_found"
    status, payload = _complete(api_key, _variables(), "not a prompt")
    assert status == 400
    assert payload["error"]["code"] == "invalid_prompt"
    assert _Handler.seen == []


def test_auto_uses_the_pinned_prompt(stack: str) -> None:
    """Assert model auto renders the team's pinned prompt, and a named model does not.

    Used by: pytest. Production code does not call it.
    Changing this: ignores pinned_prompt, or injects it when the client named a model.
    The Redis auth snapshot is deleted so the gateway reloads the column from Postgres.
    Test: `uv run pytest tests/test_prompts.py::test_auto_uses_the_pinned_prompt`.
    """
    del stack
    control = TestClient(control_app)
    created = control.post(
        "/api/prompts",
        json={"name": "refund", "template": "pinned-text", "status": "active"},
    )
    assert created.status_code == 200
    api_key = _key()
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute(
            """
            UPDATE teams
            SET pinned_prompt = 'refund'
            WHERE id = (SELECT team_id FROM api_keys WHERE key_hash = %s)
            """,
            (hash_key(api_key),),
        )
        conn.commit()

    async def drop_snapshot() -> None:
        """Delete the auth snapshot so the next call loads pinned_prompt from Postgres.

        Used by: test_auto_uses_the_pinned_prompt.
        Changing this: leaves the old snapshot, which has an empty pinned prompt.
        Test: `uv run pytest tests/test_prompts.py::test_auto_uses_the_pinned_prompt`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            await client.delete(snapshot_redis_key(hash_key(api_key)))
        finally:
            await client.aclose()

    asyncio.run(drop_snapshot())
    _Handler.seen.clear()
    status, _payload = _complete(
        api_key,
        {"model": "auto", "messages": [{"role": "user", "content": "hi"}]},
        None,
    )
    assert status == 200
    assert _system_messages() == ["pinned-text"]
    _Handler.seen.clear()
    status, _payload = _complete(
        api_key,
        {"model": "grok-4.7", "messages": [{"role": "user", "content": "hi"}]},
        None,
    )
    assert status == 200
    assert _system_messages() == []
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        conn.execute(
            """
            UPDATE teams
            SET pinned_prompt = 'missingpin'
            WHERE id = (SELECT team_id FROM api_keys WHERE key_hash = %s)
            """,
            (hash_key(api_key),),
        )
        conn.commit()
    asyncio.run(drop_snapshot())
    before = len(_Handler.seen)
    status, payload = _complete(
        api_key,
        {"model": "auto", "messages": [{"role": "user", "content": "hi"}]},
        None,
    )
    assert status == 400
    assert payload["error"]["code"] == "prompt_not_found"
    assert len(_Handler.seen) == before


def _comparison_pairs(comparison: list[dict[str, object]]) -> set[tuple[int, str]]:
    """Return the version and model pairs in a comparison list.

    Used by: the eval test.
    Changing this: treats a missing model as a pass.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    return {(int(row["version"]), str(row["model"])) for row in comparison}


def test_eval_compares_versions_and_a_second_run_fits(stack: str) -> None:
    """Assert v1 and v2 run on xAI and Groq, then a second run still succeeds on the runner budget.

    Used by: pytest. Production code does not call it.
    Changing this: scores outside the gateway, exhausts the runner budget, or leaves quality:rank
    set. The fixture teardown deletes that key.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    control = TestClient(control_app)
    created = control.post(
        "/api/prompts",
        json={"name": "refund", "template": "version-one {{word}}", "status": "active"},
    )
    assert created.status_code == 200
    drafted = control.post("/api/prompts/refund/versions", json={"template": "version-two {{word}}"})
    assert drafted.status_code == 200
    dataset = control.post(
        "/api/eval/datasets",
        json={"name": "ping", "cases": [{"variables": {"word": "pong"}, "expected": "pong"}]},
    )
    assert dataset.status_code == 200
    dataset_id = dataset.json()["id"]
    run_body = {
        "dataset_id": dataset_id,
        "prompt": "refund",
        "version_a": 1,
        "version_b": 2,
        "model_a": "grok-4.7",
        "model_b": "openai/gpt-oss-120b",
    }
    queued = control.post("/api/eval/runs", json=run_body)
    assert queued.status_code == 200
    assert queued.json()["status"] == "pending"
    _Handler.seen.clear()
    first = asyncio.run(execute_run(queued.json()["id"]))
    assert first["status"] == "done"
    assert len(_Handler.seen) == 4
    assert _system_messages().count("version-one pong") == 2
    assert _system_messages().count("version-two pong") == 2
    models = {str(body.get("model")) for body in _Handler.seen}
    assert models == {"grok-4.7", "openai/gpt-oss-120b"}
    assert all("prompt" not in body for body in _Handler.seen)
    expected_pairs = {
        (1, "grok-4.7"),
        (1, "openai/gpt-oss-120b"),
        (2, "grok-4.7"),
        (2, "openai/gpt-oss-120b"),
    }
    assert _comparison_pairs(first["comparison"]) == expected_pairs
    for row in first["comparison"]:
        assert Decimal(str(row["accuracy"])) == Decimal("1")
        assert Decimal(str(row["total_inr"])) > 0
    stored = control.get(f"/api/eval/runs/{queued.json()['id']}")
    assert stored.status_code == 200
    assert stored.json()["status"] == "done"
    assert _comparison_pairs(stored.json()["comparison"]) == expected_pairs
    again = control.post("/api/eval/runs", json=run_body)
    assert again.status_code == 200
    second = asyncio.run(execute_run(again.json()["id"]))
    assert second["status"] == "done"
    assert _comparison_pairs(second["comparison"]) == expected_pairs
    with psycopg.connect(stack) as conn:
        rows = conn.execute(
            "SELECT name, id::text, budget_inr::text, budget_tokens FROM teams"
        ).fetchall()
    assert [row[0] for row in rows] == [RUNNER_NAME]
    assert Decimal(rows[0][2]) == Decimal("100000")
    assert int(rows[0][3]) == RUNNER_BUDGET_TOKENS
    team_id = str(rows[0][1])

    async def remaining() -> str | None:
        """Read the runner team's remaining milli-rupees.

        Used by: test_eval_compares_versions_and_a_second_run_fits.
        Changing this: reads a different team's balance.
        Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            value = await client.get(f"budget:{team_id}:inr")
            ranks = await client.hgetall("quality:rank")
        finally:
            await client.aclose()
        assert "xai" in ranks
        assert "groq" in ranks
        return value if isinstance(value, str) else None

    balance = asyncio.run(remaining())
    assert balance is not None
    assert int(balance) > 90_000_000


def test_a_missing_expected_uses_the_judge_prompt(stack: str) -> None:
    """Assert a case without expected text is scored by a yes/no judge call.

    Used by: pytest. Production code does not call it.
    Changing this: treats a missing expected value as a failed exact match.
    Test: `uv run pytest tests/test_prompts.py::test_a_missing_expected_uses_the_judge_prompt`.
    """
    del stack
    control = TestClient(control_app)
    created = control.post(
        "/api/prompts",
        json={"name": "refund", "template": "Say the word.", "status": "active"},
    )
    assert created.status_code == 200
    dataset = control.post(
        "/api/eval/datasets",
        json={"name": "judge", "cases": [{"variables": {"word": "pong"}}]},
    )
    assert dataset.status_code == 200
    queued = control.post(
        "/api/eval/runs",
        json={
            "dataset_id": dataset.json()["id"],
            "prompt": "refund",
            "version_a": 1,
            "version_b": 1,
            "model_a": "grok-4.7",
            "model_b": "openai/gpt-oss-120b",
        },
    )
    assert queued.status_code == 200
    _Handler.seen.clear()
    view = asyncio.run(execute_run(queued.json()["id"]))
    assert view["status"] == "done"
    systems = _system_messages()
    assert systems.count("Reply with yes or no only.") == 2
    assert systems.count("Say the word.") == 2
    for row in view["comparison"]:
        assert Decimal(str(row["accuracy"])) == Decimal("1")
