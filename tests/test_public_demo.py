"""Public demo isolation, limits, and separation from live providers."""

from __future__ import annotations

import os
import subprocess
import sys
import time
import uuid
from pathlib import Path
from urllib.parse import urlparse, urlunparse

import httpx
import psycopg
import pytest
from psycopg import sql
from redis import Redis

from tests.test_render import free_port, wait_for

ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture
def demo_service(tmp_path: Path):
    base = os.environ.get("DATABASE_URL", "")
    redis_url = os.environ.get("REDIS_URL", "")
    if not base or not redis_url:
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    parsed = urlparse(base)
    admin_url = urlunparse(parsed._replace(path="/postgres"))
    name = "tomato_demo_" + uuid.uuid4().hex[:12]
    with psycopg.connect(admin_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    password = parsed.password or "local-test-password"
    if password == "tomato":
        password = "local-test-password"
    db = urlunparse(parsed._replace(
        netloc=f"{parsed.username or 'tomato'}:{password}@{parsed.hostname}:{parsed.port}",
        path="/" + name,
    ))
    port = free_port()
    stream = "traces-demo-" + uuid.uuid4().hex
    env = os.environ.copy()
    env.update({
        "DATABASE_URL": db,
        "REDIS_URL": redis_url,
        "PORT": str(port),
        "TOMATO_ADMIN_TOKEN": "demo-test-admin",
        "TOMATO_JUDGE_TOKEN": "",
        "TOMATO_PUBLIC_DEMO": "1",
        "TOMATO_EVAL_HOOKS": "1",
        "TRACE_STREAM": stream,
        "CACHE_EMBED": "hash",
        "PYTHONPATH": str(ROOT),
    })
    for provider in ("XAI", "GROQ", "SARVAM", "OPENAI", "GEMINI"):
        env[provider + "_API_KEY"] = ""
        env[provider + "_BASE_URL"] = "http://127.0.0.1:9/v1"
    redis = Redis.from_url(redis_url, decode_responses=True)

    def clear_limits():
        keys = list(redis.scan_iter("demo:limit:*"))
        if keys:
            redis.delete(*keys)

    clear_limits()
    log_path = tmp_path / "demo.log"
    log = log_path.open("w")
    process = subprocess.Popen(
        [sys.executable, "-m", "scripts.render_app"], cwd=ROOT, env=env,
        stdout=log, stderr=subprocess.STDOUT,
    )
    client = httpx.Client(base_url=f"http://127.0.0.1:{port}", timeout=30)
    try:
        def healthy():
            if process.poll() is not None:
                raise AssertionError(log_path.read_text())
            return client.get("/healthz").status_code == 200

        wait_for(healthy, 90)
        yield client, db, redis
    finally:
        client.close()
        if process.poll() is None:
            process.terminate()
            try:
                process.wait(timeout=25)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        log.close()
        clear_limits()
        redis.delete(stream)
        redis.close()
        with psycopg.connect(admin_url, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))


def test_public_demo_is_isolated_and_mock_only(demo_service):
    c, db, redis = demo_service
    admin = {"X-Tomato-Admin-Token": "demo-test-admin"}
    page = c.get("/api/eval/demo")
    assert page.status_code == 200
    assert "mock provider" in page.text
    assert c.get("/api/eval/demo/dashboard").status_code == 401

    private = c.post("/api/prompts", headers=admin, json={"name": "private", "template": "private prompt"})
    assert private.status_code == 200

    first = c.post("/api/eval/demo", json={})
    second = c.post("/api/eval/demo", json={})
    assert first.status_code == second.status_code == 200, first.text + second.text
    a, b = first.json(), second.json()
    assert a["provider_mode"] == "mock"
    assert a["team_id"] != b["team_id"]
    assert "demo-test-admin" not in first.text
    ha = {"Authorization": "Bearer " + a["api_key"]}
    hb = {"Authorization": "Bearer " + b["api_key"]}

    for path in ("/admin", "/dashboard", "/api/prompts/private"):
        assert c.get(path, headers=ha).status_code == 401
    assert c.post("/api/agent/refund", headers=ha, json={"message": "refund order 1001"}).status_code == 401
    assert c.post("/api/prompts/private/promote", headers=ha, json={"version": 1}).status_code == 401

    body = {"model": "auto", "messages": [{"role": "user", "content": "public demo chat"}]}
    chat = c.post("/v1/chat/completions", headers=ha, json=body)
    assert chat.status_code == 200, chat.text
    assert chat.headers["X-Tomato-Provider-Mode"] == "mock"
    assert c.post("/v1/chat/completions", headers=ha, json=body).status_code == 200
    stream = c.post("/v1/chat/completions", headers=ha, json={**body, "stream": True})
    assert stream.status_code == 200 and "data: [DONE]" in stream.text
    tools = c.post("/v1/chat/completions", headers=ha, json={
        **body, "tools": [{"type": "function", "function": {
            "name": "get_weather", "parameters": {"type": "object", "properties": {}}}}]})
    assert tools.status_code == 200
    assert tools.json()["choices"][0]["message"]["tool_calls"]

    for prompt in ("private", b["prompt"]):
        denied = c.post("/v1/chat/completions", headers={**ha, "X-Tomato-Prompt": prompt + "@active"}, json=body)
        assert denied.status_code == 403
        denied = c.post("/v1/chat/completions", headers=ha,
                        json={**body, "prompt": {"name": prompt, "version": "active"}})
        assert denied.status_code == 403

    version = c.post("/api/eval/demo/prompt/versions", headers=ha, json={"template": "Third {{word}}"})
    assert version.status_code == 200, version.text
    promoted = c.post("/api/eval/demo/prompt/promote", headers=ha, json={"version": 3})
    assert promoted.status_code == 200, promoted.text
    assert c.get("/api/eval/demo/prompt", headers=hb).json()["active"] == 1

    queued = c.post("/api/eval/demo/evals", headers=ha, json={})
    assert queued.status_code == 200, queued.text

    def finished():
        runs = c.get("/api/eval/demo/evals", headers=ha).json()["runs"]
        return runs if runs and runs[0]["status"] in {"done", "failed"} else None

    runs = wait_for(finished, 30)
    assert runs[0]["status"] == "done", runs
    assert len(runs[0]["comparison"]) == 4
    assert c.get("/api/eval/demo/evals", headers=hb).json()["runs"] == []

    refund = c.post("/api/eval/demo/refund", headers=ha, json={})
    assert refund.status_code == 200, refund.text
    assert a["order_id"] in refund.json()["decision"]
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT status FROM orders WHERE id='1001'").fetchone()[0] == "delivered"
        assert conn.execute("SELECT status FROM orders WHERE id=%s", (b["order_id"],)).fetchone()[0] == "delivered"
        assert conn.execute("SELECT status FROM orders WHERE id=%s", (a["order_id"],)).fetchone()[0] == "refunded"

    def dashboard():
        data = c.get("/api/eval/demo/dashboard", headers=ha).json()
        return data if data.get("requests", 0) >= 11 else None

    data = wait_for(dashboard, 30)
    assert data["cache_hits"] >= 1
    assert c.get("/api/eval/demo/dashboard", headers=hb).json()["requests"] == 0

    normal = c.post("/api/eval/team", json={}).json()["api_key"]
    live = c.post("/v1/chat/completions", headers={"Authorization": "Bearer " + normal}, json=body)
    assert live.status_code == 503
    assert live.json()["error"]["code"] == "provider_not_configured"

    extra = c.post(f"/admin/teams/{a['team_id']}/keys", headers=admin, json={})
    assert extra.status_code == 200
    assert extra.json()["api_key"].startswith("tomatodemo_")

    too_large = c.post("/v1/chat/completions", headers=ha,
                       json={"model": "auto", "messages": [{"role": "user", "content": "x" * 17000}]})
    assert too_large.status_code == 413

    third = c.post("/api/eval/demo", json={})
    assert third.status_code == 200
    assert c.post("/api/eval/demo", json={}).status_code == 429

    with psycopg.connect(db) as conn:
        conn.execute("UPDATE demo_sessions SET expires_at=now()-interval '2 hours' WHERE team_id=%s",
                     (a["team_id"],))
    assert c.post("/v1/chat/completions", headers=ha, json=body).status_code == 401
    assert c.get("/api/eval/demo/dashboard", headers=ha).status_code == 401

    for key in list(redis.scan_iter("demo:limit:create:*")):
        redis.delete(key)
    time.sleep(0.5)
    assert c.post("/api/eval/demo", json={}).status_code == 200
    with psycopg.connect(db) as conn:
        assert conn.execute("SELECT 1 FROM teams WHERE id=%s", (a["team_id"],)).fetchone() is None
        assert conn.execute("SELECT 1 FROM prompts WHERE name='private'").fetchone() is not None


def test_demo_disabled_by_default(monkeypatch):
    from fastapi.testclient import TestClient

    from control.app import app

    monkeypatch.delenv("TOMATO_PUBLIC_DEMO", raising=False)
    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", "admin")
    with TestClient(app) as client:
        assert client.post("/api/eval/demo", json={}).status_code == 404
        assert client.get("/api/eval/demo").status_code == 404


def test_gemini_is_optional(monkeypatch):
    from shared.providers import load_providers

    monkeypatch.delenv("GEMINI_API_KEY", raising=False)
    assert "gemini" not in [p.name for p in load_providers()]
    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini")
    gemini = next(p for p in load_providers() if p.name == "gemini")
    assert gemini.base_url == "https://generativelanguage.googleapis.com/v1beta/openai"
    assert gemini.default_model("best_quality") == "gemini-3.5-flash-lite"
