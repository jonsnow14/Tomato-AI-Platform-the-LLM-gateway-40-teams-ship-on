"""Admin pages create a team, edit it, and promote a prompt through the same handlers."""

from __future__ import annotations

import asyncio
import logging
import os
import re
import uuid
from collections.abc import Iterator
from decimal import Decimal
from urllib.parse import urlparse, urlunparse

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql
from redis.asyncio import Redis

from control.app import app as control_app
from shared.auth import read_snapshot
from shared.budgets import budget_inr_key, budget_tokens_key, window_key
from shared.keys import hash_key
from shared.migrate import apply_migrations
from shared.prompts import prompt_redis_key

_KEY = re.compile(r"tomato_[A-Za-z0-9_-]{20,}")


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the database_url fixture.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


@pytest.fixture()
def database_url(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Create tomato_p10a_<id>, apply migrations, and drop the database afterwards.

    Used by: test_admin_pages_create_update_and_promote.
    Changing this: writes admin teams into the shared tomato database.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    name = "tomato_p10a_" + uuid.uuid4().hex[:12]
    admin = _with_database(base, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    url = _with_database(base, name)
    apply_migrations(url)
    monkeypatch.setenv("DATABASE_URL", url)
    try:
        yield url
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))


def _redis_delete(*keys: str) -> None:
    """Delete the listed Redis keys. An empty list does nothing.

    Used by: the admin test after it has read the snapshots.
    Changing this: leaves apikey snapshots and budget balances in the shared Redis.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    if not keys:
        return

    async def delete() -> None:
        """Delete the keys and close the client.

        Used by: _redis_delete.
        Changing this: deletes a different key than the one the test created.
        Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            await client.delete(*keys)
        finally:
            await client.aclose()

    asyncio.run(delete())


def _snapshot(plaintext: str) -> dict[str, object]:
    """Return the Redis snapshot for one plaintext key.

    Used by: the admin test, after a form save.
    Changing this: reads Postgres and misses a snapshot the gateway would use.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    loaded = asyncio.run(read_snapshot(hash_key(plaintext)))
    assert isinstance(loaded, dict)
    return loaded


def _balances(team_id: str) -> tuple[str | None, str | None, str | None]:
    """Return the remaining milli-rupees, tokens, and window start for a team.

    Used by: the admin test, after the budget form.
    Changing this: hides a cap the next reserve would still enforce.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """

    async def read() -> tuple[str | None, str | None, str | None]:
        """Read the three budget keys and close the client.

        Used by: _balances.
        Changing this: reads a different team's balance.
        Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            values = await client.mget(
                budget_inr_key(team_id),
                budget_tokens_key(team_id),
                window_key(team_id),
            )
        finally:
            await client.aclose()
        return values[0], values[1], values[2]

    return asyncio.run(read())


def test_admin_pages_create_update_and_promote(database_url: str, caplog: pytest.LogCaptureFixture) -> None:
    """Assert the forms and JSON create, edit, show a key once, and promote a prompt.

    Used by: pytest. Production code does not call it. A browser is not used.
    Changing this: lets the page write Redis on its own, or shows the plaintext key again.
    Admin teams refill. The log capture must not contain the plaintext key.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    del database_url
    caplog.set_level(logging.DEBUG)
    client = TestClient(control_app)
    prompt = "p10" + uuid.uuid4().hex[:8]
    created_form = client.post(
        "/admin/teams",
        data={
            "name": "Ops <east>",
            "rpm": "60",
            "budget_inr": "1000",
            "budget_tokens": "1000000",
            "policy": "best_quality",
            "blocked_topics": "",
        },
    )
    assert created_form.status_code == 200
    found = _KEY.search(created_form.text)
    assert found is not None
    plaintext = found.group(0)
    assert plaintext in created_form.text
    team_id = created_form.text.split("/admin/teams/")[1].split('"')[0]
    listing = client.get("/admin")
    assert listing.status_code == 200
    assert "Ops &lt;east&gt;" in listing.text
    assert plaintext not in listing.text
    budget = client.post(
        f"/admin/teams/{team_id}/budget",
        data={"rpm": "120", "budget_inr": "25.5", "budget_tokens": "9000"},
    )
    assert budget.status_code == 200
    assert "Refill is on." in budget.text
    assert plaintext not in budget.text
    policy = client.post(
        f"/admin/teams/{team_id}/policy",
        data={"policy": "fastest", "shadow_model": "openai/gpt-oss-20b"},
    )
    assert policy.status_code == 200
    assert "openai/gpt-oss-20b" in policy.text
    assert "fastest" in policy.text
    topics = client.post(
        f"/admin/teams/{team_id}/topics",
        data={"blocked_topics": "refunds, secrets"},
    )
    assert topics.status_code == 200
    assert "refunds" in topics.text
    assert "secrets" in topics.text
    rejected = client.post(
        f"/admin/teams/{team_id}/policy",
        json={"policy": "luxury", "shadow_model": ""},
    )
    assert rejected.status_code == 400
    assert rejected.json()["error"]["code"] == "invalid_admin_body"
    snap = _snapshot(plaintext)
    assert snap["rpm"] == 120
    assert snap["policy"] == "fastest"
    assert snap["shadow_model"] == "openai/gpt-oss-20b"
    assert snap["budget_refill"] is True
    assert Decimal(str(snap["budget_inr"])) == Decimal("25.5")
    assert snap["budget_tokens"] == 9000
    assert set(snap["blocked_topics"]) == {"refunds", "secrets"}  # type: ignore[arg-type]
    milli, tokens, window = _balances(team_id)
    assert milli == "25500"
    assert tokens == "9000"
    assert window is not None and int(window) > 0
    extra = client.post(f"/admin/teams/{team_id}/keys")
    assert extra.status_code == 200
    second = _KEY.search(extra.text)
    assert second is not None
    second_key = second.group(0)
    assert second_key != plaintext
    page = client.get(f"/admin/teams/{team_id}")
    assert plaintext not in page.text
    assert second_key not in page.text
    second_snap = _snapshot(second_key)
    assert second_snap["policy"] == "fastest"
    assert second_snap["shadow_model"] == "openai/gpt-oss-20b"
    missing = client.get("/admin/teams/not-a-uuid")
    assert missing.status_code == 404
    created_json = client.post(
        "/admin/teams",
        json={
            "name": "json-team",
            "rpm": 10,
            "budget_inr": "2",
            "budget_tokens": 20,
            "policy": "cheapest",
            "blocked_topics": ["a"],
        },
    )
    assert created_json.status_code == 200
    body = created_json.json()
    assert body["api_key"].startswith("tomato_")
    json_page = client.get(f"/admin/teams/{body['team_id']}")
    assert body["api_key"] not in json_page.text
    assert "Refill is on." in json_page.text
    made = client.post(
        "/api/prompts",
        json={"name": prompt, "template": "version-one", "status": "active"},
    )
    assert made.status_code == 200
    drafted = client.post(f"/api/prompts/{prompt}/versions", json={"template": "version-two"})
    assert drafted.status_code == 200
    assert drafted.json()["version"] == 2
    promoted = client.post("/admin/prompts/promote", data={"name": prompt, "version": "2"})
    assert promoted.status_code == 200
    current = client.get(f"/api/prompts/{prompt}")
    assert current.status_code == 200
    assert current.json()["active"] == 2
    logged = " ".join(record.getMessage() for record in caplog.records)
    assert plaintext not in logged
    assert second_key not in logged
    assert body["api_key"] not in logged
    _redis_delete(
        f"apikey:{hash_key(plaintext)}",
        f"apikey:{hash_key(second_key)}",
        f"apikey:{hash_key(body['api_key'])}",
        budget_inr_key(team_id),
        budget_tokens_key(team_id),
        window_key(team_id),
        budget_inr_key(body["team_id"]),
        budget_tokens_key(body["team_id"]),
        window_key(body["team_id"]),
        prompt_redis_key(prompt),
    )
