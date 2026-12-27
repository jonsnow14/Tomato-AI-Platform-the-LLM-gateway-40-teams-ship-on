"""Tests for the authenticated HTTPS spend MCP endpoint (/mcp and /api/eval/mcp)."""

from __future__ import annotations

import base64
import os
import uuid
from datetime import datetime, timezone
from decimal import Decimal

import psycopg
import pytest
from fastapi.testclient import TestClient

from control.app import app as control_app
from scripts.vercel_config import build_config
from shared.judge_view import JudgeViewSecurity, PUBLIC_VIEW_PASSWORD, VIEW_USERNAME
from shared.migrate import apply_migrations


def _basic(user: str, password: str) -> str:
    raw = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
    return f"Basic {raw}"


def _client() -> TestClient:
    return TestClient(JudgeViewSecurity(control_app, service="control"))


def test_mcp_requires_authentication(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TOMATO_REQUIRE_AUTH", "1")
    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", "test-admin-secret")
    client = _client()
    payload = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
    for path in ("/mcp", "/api/eval/mcp"):
        resp = client.post(path, json=payload)
        assert resp.status_code == 401


def test_mcp_judge_view_initialize_list_and_notification(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TOMATO_REQUIRE_AUTH", "1")
    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", "test-admin-secret")
    monkeypatch.setenv("TOMATO_JUDGE_VIEW_PASSWORD", PUBLIC_VIEW_PASSWORD)
    client = _client()
    headers = {"Authorization": _basic(VIEW_USERNAME, PUBLIC_VIEW_PASSWORD)}

    for path in ("/mcp", "/api/eval/mcp"):
        init = client.post(path, headers=headers, json={"jsonrpc": "2.0", "id": 1, "method": "initialize"})
        assert init.status_code == 200
        assert init.json()["result"]["serverInfo"]["name"] == "tomato-spend"

        listed = client.post(path, headers=headers, json={"jsonrpc": "2.0", "id": 2, "method": "tools/list"})
        assert listed.status_code == 200
        tools = listed.json()["result"]["tools"]
        assert [t["name"] for t in tools] == ["top_spend"]

        notif = client.post(path, headers=headers, json={"jsonrpc": "2.0", "method": "notifications/initialized"})
        assert notif.status_code == 202


def test_mcp_admin_and_judge_token_and_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TOMATO_REQUIRE_AUTH", "1")
    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", "test-admin-secret")
    monkeypatch.setenv("TOMATO_JUDGE_TOKEN", "test-judge-secret")
    client = _client()

    admin_ping = client.post(
        "/mcp",
        headers={"X-Tomato-Admin-Token": "test-admin-secret"},
        json={"jsonrpc": "2.0", "id": 7, "method": "ping"},
    )
    assert admin_ping.status_code == 200
    assert admin_ping.json()["result"] == {}

    judge_bad_tool = client.post(
        "/api/eval/mcp",
        headers={"X-Tomato-Judge-Token": "test-judge-secret"},
        json={"jsonrpc": "2.0", "id": 8, "method": "tools/call", "params": {"name": "drop_table", "arguments": {}}},
    )
    assert judge_bad_tool.status_code == 200
    assert judge_bad_tool.json()["error"]["code"] == -32602

    bad_json = client.post(
        "/mcp",
        headers={"X-Tomato-Admin-Token": "test-admin-secret"},
        content=b"not-json",
        headers_extra=None,
    ) if False else client.post(
        "/mcp",
        headers={"X-Tomato-Admin-Token": "test-admin-secret", "Content-Type": "application/json"},
        content=b"not-json",
    )
    assert bad_json.status_code == 400
    assert bad_json.json()["error"]["code"] == -32700


def test_mcp_vercel_rewrite_includes_mcp() -> None:
    cfg = build_config("https://tomato.example.com")
    sources = {rule["source"] for rule in cfg["rewrites"]}
    assert "/mcp" in sources


def test_mcp_top_spend_over_http_returns_highest_team(monkeypatch: pytest.MonkeyPatch) -> None:
    db_url = os.environ.get("DATABASE_URL", "")
    if not db_url:
        pytest.skip("DATABASE_URL is required")
    apply_migrations()
    monkeypatch.setenv("TOMATO_REQUIRE_AUTH", "1")
    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", "test-admin-secret")
    monkeypatch.setenv("TOMATO_JUDGE_VIEW_PASSWORD", PUBLIC_VIEW_PASSWORD)

    day = "2026-12-20"
    ts = datetime(2026, 12, 20, 12, 0, tzinfo=timezone.utc)
    t1, t2, k1, k2 = uuid.uuid4(), uuid.uuid4(), uuid.uuid4(), uuid.uuid4()
    with psycopg.connect(db_url) as conn:
        with conn.transaction():
            conn.execute(
                "INSERT INTO teams (id, name, rpm, budget_inr, budget_tokens, policy) VALUES (%s, %s, 60, 1000, 1000000, 'best_quality')",
                (t1, "mcp-alpha"),
            )
            conn.execute(
                "INSERT INTO teams (id, name, rpm, budget_inr, budget_tokens, policy) VALUES (%s, %s, 60, 1000, 1000000, 'best_quality')",
                (t2, "mcp-beta"),
            )
            conn.execute(
                "INSERT INTO api_keys (id, team_id, key_hash, rpm) VALUES (%s, %s, %s, 60)",
                (k1, t1, "h1-" + k1.hex),
            )
            conn.execute(
                "INSERT INTO api_keys (id, team_id, key_hash, rpm) VALUES (%s, %s, %s, 60)",
                (k2, t2, "h2-" + k2.hex),
            )
            conn.execute(
                """
                INSERT INTO traces (
                    request_id, team_id, key_id, policy, provider, requested_model, outbound_model,
                    status, latency_ms, prompt_tokens, completion_tokens, inr, created_at
                ) VALUES (%s, %s, %s, 'best_quality', 'sarvam', 'sarvam-105b', 'sarvam-105b', 'success', 40, 10, 10, %s, %s)
                """,
                (uuid.uuid4(), t1, k1, Decimal("12.5"), ts),
            )
            conn.execute(
                """
                INSERT INTO traces (
                    request_id, team_id, key_id, policy, provider, requested_model, outbound_model,
                    status, latency_ms, prompt_tokens, completion_tokens, inr, created_at
                ) VALUES (%s, %s, %s, 'best_quality', 'sarvam', 'sarvam-105b', 'sarvam-105b', 'success', 40, 10, 10, %s, %s)
                """,
                (uuid.uuid4(), t2, k2, Decimal("999.75"), ts),
            )
    try:
        client = _client()
        headers = {"Authorization": _basic(VIEW_USERNAME, PUBLIC_VIEW_PASSWORD)}
        resp = client.post(
            "/mcp",
            headers=headers,
            json={
                "jsonrpc": "2.0",
                "id": 9,
                "method": "tools/call",
                "params": {"name": "top_spend", "arguments": {"day": day}},
            },
        )
        assert resp.status_code == 200
        result = resp.json()["result"]
        assert result["isError"] is False
        text = result["content"][0]["text"]
        assert "mcp-beta" in text
        assert "999.75" in text
        assert day in text
    finally:
        with psycopg.connect(db_url) as conn:
            with conn.transaction():
                conn.execute("DELETE FROM traces WHERE team_id IN (%s, %s)", (t1, t2))
                conn.execute("DELETE FROM api_keys WHERE team_id IN (%s, %s)", (t1, t2))
                conn.execute("DELETE FROM teams WHERE id IN (%s, %s)", (t1, t2))
