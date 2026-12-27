"""MCP top_spend reads successful trace rows for one UTC day."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import uuid
from collections.abc import Iterator
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse, urlunparse

import psycopg
import pytest
from psycopg import sql

from mcp_spend.server import handle, top_team
from shared.migrate import apply_migrations


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the database_url fixture.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


@pytest.fixture()
def database_url(monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Create tomato_p10m_<id>, apply migrations, and drop the database afterwards.

    Used by: the spend tests.
    Changing this: runs top_spend against the shared tomato database.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base:
        pytest.skip("DATABASE_URL is required")
    name = "tomato_p10m_" + uuid.uuid4().hex[:12]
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


def _team(conn: psycopg.Connection, name: str) -> tuple[str, str]:
    """Insert one team and one key. Return the team id and the key id.

    Used by: test_top_spend_returns_the_highest_team.
    Changing this: inserts a trace whose team foreign key does not exist.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    team_id = str(uuid.uuid4())
    key_id = str(uuid.uuid4())
    conn.execute(
        """
        INSERT INTO teams (id, name, rpm, budget_inr, budget_tokens, policy)
        VALUES (%s, %s, 60, 10, 1000, 'best_quality')
        """,
        (team_id, name),
    )
    conn.execute(
        """
        INSERT INTO api_keys (id, team_id, key_hash, rpm)
        VALUES (%s, %s, %s, 60)
        """,
        (key_id, team_id, "hash-" + key_id),
    )
    return team_id, key_id


def _trace(
    conn: psycopg.Connection,
    team_id: str,
    key_id: str,
    when: datetime,
    amount: str,
    status: str,
) -> None:
    """Insert one trace row at a UTC timestamp.

    Used by: test_top_spend_returns_the_highest_team.
    Changing this: puts the spend on a different day than the assertion.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    conn.execute(
        """
        INSERT INTO traces (
            request_id, team_id, key_id, requested_model, policy, provider, status, inr, created_at
        )
        VALUES (%s, %s, %s, 'grok-4.7', 'best_quality', 'xai', %s, %s, %s)
        """,
        (str(uuid.uuid4()), team_id, key_id, status, amount, when),
    )


def test_top_spend_returns_the_highest_team(database_url: str) -> None:
    """Assert top_spend sums successful rows, breaks ties by name, and ignores other days.

    Used by: pytest. Production code does not call it.
    Changing this: lets an error row or the next UTC day decide the winner.
    The tool text names the team id. initialize and tools/list advertise top_spend.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    del database_url
    day = datetime(2026, 12, 1, tzinfo=timezone.utc)
    tie_day = datetime(2026, 12, 2, tzinfo=timezone.utc)
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        mango, mango_key = _team(conn, "mango")
        apple, apple_key = _team(conn, "apple")
        alpha, alpha_key = _team(conn, "alpha")
        zeta, zeta_key = _team(conn, "zeta")
        _trace(conn, mango, mango_key, day + timedelta(hours=1), "10", "success")
        _trace(conn, mango, mango_key, day + timedelta(hours=2), "4", "success")
        _trace(conn, apple, apple_key, day + timedelta(hours=3), "100", "error")
        _trace(conn, apple, apple_key, day + timedelta(days=3), "9", "success")
        _trace(conn, zeta, zeta_key, tie_day, "5", "success")
        _trace(conn, alpha, alpha_key, tie_day + timedelta(hours=4), "5", "success")
        conn.commit()
    listed = handle({"jsonrpc": "2.0", "id": 1, "method": "tools/list"})
    assert listed is not None
    names = [tool["name"] for tool in listed["result"]["tools"]]
    assert names == ["top_spend"]
    started = handle({"jsonrpc": "2.0", "id": 2, "method": "initialize"})
    assert started is not None
    assert started["result"]["protocolVersion"] == "2024-11-05"
    assert handle({"jsonrpc": "2.0", "method": "notifications/initialized"}) is None
    called = handle(
        {
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {"name": "top_spend", "arguments": {"day": "2026-12-01"}},
        }
    )
    assert called is not None
    assert called["result"]["isError"] is False
    text = called["result"]["content"][0]["text"]
    assert text == top_team("2026-12-01")
    assert text == f"team mango ({mango}) spent 14 INR on 2026-12-01"
    assert top_team("2026-12-02") == f"team alpha ({alpha}) spent 5 INR on 2026-12-02"
    assert top_team("2026-12-03") == "no spend on 2026-12-03"


def test_top_spend_rejects_a_bad_day(database_url: str) -> None:
    """Assert a day that is not YYYY-MM-DD is a tool error and does not query spend.

    Used by: pytest. Production code does not call it.
    Changing this: treats yesterday or 2026-13-01 as a real day.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_rejects_a_bad_day`.
    """
    del database_url
    called = handle(
        {
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {"name": "top_spend", "arguments": {"day": "2026-13-01"}},
        }
    )
    assert called is not None
    assert called["result"]["isError"] is True
    assert called["result"]["content"][0]["text"] == "day must be YYYY-MM-DD"
    unknown = handle(
        {
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {"name": "other", "arguments": {}},
        }
    )
    assert unknown is not None
    assert unknown["error"]["code"] == -32602


def test_mcp_stdio_answers_initialize() -> None:
    """Assert python -m mcp_spend answers one JSON line with a standard JSON line.

    Used by: pytest. Production code does not call it.
    Changing this: lets the module exit before initialize, or write a bare line.
    The process is not a Compose service. This test does not need a database.
    Test: `uv run pytest tests/test_spend.py::test_mcp_stdio_answers_initialize`.
    """
    completed = subprocess.run(
        [sys.executable, "-m", "mcp_spend"],
        input=b'{"jsonrpc":"2.0","id":1,"method":"initialize"}\n',
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert completed.returncode == 0
    raw = completed.stdout
    assert raw.endswith(b"\n")
    assert len(raw.splitlines()) == 1
    loaded = json.loads(raw)
    assert loaded["id"] == 1
    assert loaded["result"]["serverInfo"]["name"] == "tomato-spend"


def test_top_spend_accepts_yesterday_and_legacy_framing(database_url: str) -> None:
    """Assert yesterday resolves to the previous UTC day and legacy framing still works.

    Used by: pytest.
    Changing this: breaks relative-day queries or existing Content-Length clients.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_accepts_yesterday_and_legacy_framing`.
    """
    del database_url
    yesterday = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    assert top_team("yesterday") == top_team(yesterday)
    message = json.dumps({"jsonrpc": "2.0", "id": 2, "method": "ping"}).encode()
    completed = subprocess.run(
        [sys.executable, "-m", "mcp_spend"],
        input=f"Content-Length: {len(message)}\r\n\r\n".encode() + message,
        capture_output=True,
        timeout=10,
        check=False,
    )
    assert completed.returncode == 0
    assert completed.stdout.startswith(b"Content-Length:")
    assert json.loads(completed.stdout.split(b"\r\n\r\n", 1)[1])["result"] == {}
