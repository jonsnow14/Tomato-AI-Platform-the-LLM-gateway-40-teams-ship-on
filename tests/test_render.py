"""Single-process Render deployment."""

from __future__ import annotations

import json
import os
import socket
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

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def test_render_requires_authentication_and_managed_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts.render_app import configure

    monkeypatch.delenv("TOMATO_ADMIN_TOKEN", raising=False)
    with pytest.raises(RuntimeError, match="TOMATO_ADMIN_TOKEN"):
        configure()
    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", "admin")
    monkeypatch.setenv("DATABASE_URL", "postgresql://user:secret@db.example/tomato")
    monkeypatch.setenv("REDIS_URL", "https://redis.example")
    with pytest.raises(RuntimeError, match="REDIS_URL"):
        configure()
    blueprint = (ROOT / "render.yaml").read_text()
    assert "plan: free" in blueprint
    assert blueprint.count("  - type:") == 1
    assert "databases:" not in blueprint


def wait_for(check, timeout: float = 30):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            last = check()
            if last:
                return last
        except httpx.HTTPError:
            pass
        time.sleep(0.1)
    raise AssertionError(f"timed out; last result: {last}")


def test_combined_service_end_to_end(tmp_path: Path) -> None:
    base = os.environ.get("DATABASE_URL", "")
    redis_url = os.environ.get("REDIS_URL", "")
    if not base or not redis_url:
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    parsed = urlparse(base)
    admin_url = urlunparse(parsed._replace(path="/postgres"))
    name = "tomato_render_" + uuid.uuid4().hex[:12]
    stream = "traces-render-" + uuid.uuid4().hex
    redis = Redis.from_url(redis_url, decode_responses=True)
    saved_runner = redis.get("eval:runner:api_key")
    saved_agent = redis.get("refund:agent:api_key")
    with psycopg.connect(admin_url, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))

    port = free_port()
    origin = f"http://127.0.0.1:{port}"
    host = parsed.hostname or "127.0.0.1"
    password = parsed.password or "local-test-password"
    if password == "tomato":
        password = "local-test-password"
    db_url = urlunparse(parsed._replace(
        netloc=f"{parsed.username or 'tomato'}:{password}@{host}:{parsed.port}",
        path="/" + name,
    ))
    env = os.environ.copy()
    env.update({
        "DATABASE_URL": db_url,
        "REDIS_URL": redis_url,
        "PORT": str(port),
        "TOMATO_ADMIN_TOKEN": "render-admin",
        "TOMATO_JUDGE_TOKEN": "render-judge",
        "TOMATO_EVAL_HOOKS": "1",
        "TRACE_STREAM": stream,
        "CACHE_EMBED": os.environ.get("TOMATO_RENDER_TEST_EMBED", "hash"),
        "PYTHONPATH": str(ROOT),
        "PUBLIC_ORIGIN": "https://example.vercel.app",
    })
    for provider in ("XAI", "GROQ", "SARVAM", "OPENAI"):
        env[provider + "_API_KEY"] = "test-groq" if provider == "GROQ" else ""
        env[provider + "_BASE_URL"] = "http://127.0.0.1:9/v1"

    log_path = tmp_path / "render.log"
    log = log_path.open("w")
    process = subprocess.Popen(
        [sys.executable, "-m", "scripts.render_app"],
        cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT,
    )
    admin = {"X-Tomato-Admin-Token": "render-admin"}
    judge = {"X-Tomato-Judge-Token": "render-judge"}
    client = httpx.Client(base_url=origin, timeout=60)

    def memory() -> float:
        for line in Path(f"/proc/{process.pid}/status").read_text().splitlines():
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) / 1024
        return 0

    try:
        def healthy():
            if process.poll() is not None:
                raise AssertionError(log_path.read_text())
            return client.get("/healthz").status_code == 200

        wait_for(healthy, 90)
        assert client.get("/admin").status_code == 401
        assert client.get("/dashboard").status_code == 401
        assert client.get("/admin", headers=admin).status_code == 200
        assert client.get("/admin", headers=judge).status_code == 401
        assert client.post("/api/agent/refund", json={"message": "refund order 1001"}).status_code == 401
        assert client.post("/refund", json={"message": "refund order 1001"}).status_code == 404
        assert client.post("/api/agent/refund", json={}, headers=admin).status_code == 400

        team = client.post("/api/eval/team", json={})
        assert team.status_code == 200, team.text
        auth = {"Authorization": "Bearer " + team.json()["api_key"], **judge}
        marker = "render-check-" + uuid.uuid4().hex
        body = {"model": "auto", "messages": [{"role": "user", "content": marker}]}
        chat = client.post("/v1/chat/completions", json=body, headers=auth)
        assert chat.status_code == 200, chat.text
        assert chat.headers["X-Tomato-Provider-Mode"] == "mock"
        assert "pong" in chat.text

        streamed = client.post("/v1/chat/completions", json={**body, "stream": True}, headers=auth)
        assert streamed.status_code == 200, streamed.text
        assert "data: [DONE]" in streamed.text

        wait_for(lambda: marker in client.get("/dashboard", headers=admin).text)

        prompt = "render" + uuid.uuid4().hex[:8]
        created = client.post("/api/prompts", headers=judge,
                              json={"name": prompt, "template": "v1 {{word}}", "status": "active"})
        assert created.status_code == 200, created.text
        assert client.post(f"/api/prompts/{prompt}/versions", headers=judge,
                           json={"template": "v2 {{word}}"}).status_code == 200
        dataset = client.post("/api/eval/datasets", headers=judge, json={
            "name": "render", "cases": [{"variables": {"word": "pong"}, "expected": "pong"}]})
        assert dataset.status_code == 200, dataset.text
        queued = client.post("/api/eval/runs", headers=judge, json={
            "dataset_id": dataset.json()["id"], "prompt": prompt,
            "version_a": 1, "version_b": 2,
            "model_a": "grok-4.7", "model_b": "openai/gpt-oss-20b"})
        assert queued.status_code == 200, queued.text
        run_id = queued.json()["id"]

        def finished():
            view = client.get(f"/api/eval/runs/{run_id}", headers=judge).json()
            return view if view.get("status") in {"done", "failed"} else None

        view = wait_for(finished, 60)
        assert view["status"] == "done", view

        refund = client.post("/api/agent/refund", headers=judge,
                             json={"message": "refund order 1001"})
        assert refund.status_code == 200, refund.text
        assert refund.headers["X-Tomato-Provider-Mode"] == "mock"
        assert "decision" in refund.json()

        wait_for(lambda: redis.xlen(stream) == 0)
        time.sleep(1)
        before = redis.info("commandstats")

        def pg_connections() -> int:
            with psycopg.connect(admin_url, autocommit=True) as conn:
                return int(conn.execute(
                    "SELECT count(*) FROM pg_stat_activity WHERE datname = %s", (name,)
                ).fetchone()[0])

        assert pg_connections() == 0
        time.sleep(2)
        after = redis.info("commandstats")
        for command in ("xreadgroup", "xautoclaim", "xgroup"):
            key = "cmdstat_" + command
            assert before.get(key, {}).get("calls", 0) == after.get(key, {}).get("calls", 0)
        assert pg_connections() == 0

        peak = memory()
        report = os.environ.get("TOMATO_RENDER_MEMORY_REPORT")
        if report:
            Path(report).write_text(json.dumps({"embed": env["CACHE_EMBED"], "peak_mib": round(peak, 1)}))
        assert peak < 512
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
        redis.delete(stream)
        for key, value in (("eval:runner:api_key", saved_runner), ("refund:agent:api_key", saved_agent)):
            if value is None:
                redis.delete(key)
            else:
                redis.set(key, value)
        redis.close()
        with psycopg.connect(admin_url, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))
