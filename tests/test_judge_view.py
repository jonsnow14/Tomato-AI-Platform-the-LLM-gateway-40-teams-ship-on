from __future__ import annotations

import base64
import json
import os
import re
import subprocess
import sys
import uuid
from pathlib import Path

import psycopg
import pytest
import redis
from fastapi.testclient import TestClient
from psycopg import sql
from psycopg.types.json import Json

from agent.app import app as agent_app
from control.app import app as control_app
from gateway.app import app as gateway_app
from scripts.local_native import read_env
from scripts.render_app import Combined
from shared.keys import hash_key
from shared.migrate import apply_migrations

ROOT = Path(__file__).resolve().parent.parent
VIEW = "tomato-public-judge-view"
ADMIN = "private-admin-test-credential"
JUDGE = "private-verification-test-credential"
PROVIDER = "private-provider-test-credential"


def basic(user: str, password: str) -> dict[str, str]:
    encoded = base64.b64encode(f"{user}:{password}".encode()).decode()
    return {"Authorization": f"Basic {encoded}"}


VIEWER = basic("judge", VIEW)
OWNER = basic("admin", ADMIN)


@pytest.fixture()
def data(monkeypatch):
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    from urllib.parse import urlparse, urlunparse

    parsed = urlparse(base)
    name = "tomato_view_" + uuid.uuid4().hex[:12]
    maintenance = urlunparse(parsed._replace(path="/postgres"))
    with psycopg.connect(maintenance, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    url = urlunparse(parsed._replace(path="/" + name))
    prompt = "view_" + uuid.uuid4().hex[:10]
    cache = redis.Redis.from_url(os.environ["REDIS_URL"])
    try:
        apply_migrations(url)
        monkeypatch.setenv("DATABASE_URL", url)
        monkeypatch.setenv("TOMATO_ADMIN_TOKEN", ADMIN)
        monkeypatch.setenv("TOMATO_JUDGE_TOKEN", JUDGE)
        monkeypatch.setenv("TOMATO_JUDGE_VIEW_PASSWORD", VIEW)
        monkeypatch.setenv("TOMATO_REQUIRE_ADMIN", "1")
        monkeypatch.setenv("TOMATO_EVAL_HOOKS", "1")
        monkeypatch.setenv("TOMATO_PUBLIC_DEMO", "1")
        monkeypatch.setenv("GROQ_API_KEY", PROVIDER)
        monkeypatch.delenv("VM_PUBLIC_IP", raising=False)

        client = TestClient(control_app)
        created = client.post(
            "/admin/teams",
            headers={**OWNER, "Content-Type": "application/json"},
            json={
                "name": "Support team",
                "rpm": 12,
                "budget_inr": "25",
                "budget_tokens": 20000,
                "policy": "cheapest",
                "blocked_topics": ["gambling"],
            },
        )
        assert created.status_code == 200, created.text
        team = created.json()["team_id"]
        key = created.json()["api_key"]
        run = str(uuid.uuid4())
        dataset = str(uuid.uuid4())
        request = str(uuid.uuid4())
        sensitive = (
            f"alice@example.com 9876543210 {ADMIN} {JUDGE} {PROVIDER} {key} "
            f"postgresql://someone:db-password@localhost/db"
        )
        with psycopg.connect(url) as conn:
            conn.execute(
                "UPDATE teams SET blocked_topics=%s, shadow_model=%s WHERE id=%s",
                (["gambling", "alice@example.com"], PROVIDER, team),
            )
            private_team = str(uuid.uuid4())
            conn.execute(
                """
                INSERT INTO teams (id, name, rpm, budget_inr, budget_tokens)
                VALUES (%s, %s, 5, 10, 100)
                """,
                (private_team, "Contact alice@example.com"),
            )
            key_id = conn.execute("SELECT id FROM api_keys WHERE team_id=%s", (team,)).fetchone()[0]
            prompt_id = str(uuid.uuid4())
            conn.execute("INSERT INTO prompts (id, name) VALUES (%s, %s)", (prompt_id, prompt))
            conn.execute(
                """
                INSERT INTO prompt_versions (id, prompt_id, version, template, status, response_schema)
                VALUES (%s, %s, 1, %s, 'active', %s),
                       (%s, %s, 2, 'Second draft', 'draft', NULL)
                """,
                (
                    str(uuid.uuid4()), prompt_id, "Answer politely. " + sensitive,
                    Json({"password": "schema-private-value", "type": "object"}),
                    str(uuid.uuid4()), prompt_id,
                ),
            )
            conn.execute("INSERT INTO eval_datasets (id, name) VALUES (%s, 'dataset')", (dataset,))
            conn.execute(
                """
                INSERT INTO eval_runs
                    (id, dataset_id, prompt_name, version_a, version_b, model_a, model_b, status)
                VALUES (%s, %s, %s, 1, 2, 'model-a', 'model-b', 'done')
                """,
                (run, dataset, prompt),
            )
            conn.execute(
                """
                INSERT INTO traces
                    (request_id, team_id, key_id, requested_model, outbound_model, policy,
                     provider, status, messages)
                VALUES (%s, %s, %s, 'auto', 'model-a', 'cheapest', 'mock', 'success', %s)
                """,
                (
                    request, team, key_id,
                    Json([{"role": "user", "content": "My name is Private Person. " + sensitive}]),
                ),
            )
        cache.delete("prompt:" + prompt)
        yield {
            "url": url, "team": team, "key": key, "prompt": prompt, "run": run,
            "dataset": dataset, "cache": cache,
        }
    finally:
        cache.delete("prompt:" + prompt)
        cache.close()
        with psycopg.connect(maintenance, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.mark.parametrize("combined", [False, True])
def test_judge_views_actual_data_with_redaction(data, combined):
    client = TestClient(Combined() if combined else control_app)
    team, prompt, run = data["team"], data["prompt"], data["run"]
    paths = [
        "/admin", f"/admin/teams/{team}", "/admin/prompts", "/dashboard",
        f"/api/prompts/{prompt}", f"/api/eval/runs/{run}",
    ]
    pages = {}
    for path in paths:
        response = client.get(path, headers=VIEWER)
        assert response.status_code == 200, (path, response.text)
        pages[path] = response.text
        assert "no-store" in response.headers["cache-control"]
        for secret in (
            ADMIN, JUDGE, PROVIDER, data["key"], hash_key(data["key"]),
            "alice@example.com", "9876543210", "db-password", "Private Person",
            "schema-private-value",
        ):
            assert secret not in response.text, (path, secret)
        if response.headers["content-type"].startswith("text/html"):
            assert "<form" not in response.text
            assert "Read-only judge view" in response.text

    assert "Support team" in pages["/admin"]
    assert "cheapest" in pages["/admin"]
    assert prompt in pages["/admin"]
    assert "/admin/teams/new" not in pages["/admin"]
    assert "20000" in pages[f"/admin/teams/{team}"]
    assert "Second draft" in pages["/admin/prompts"]
    assert run in pages["/admin/prompts"]
    dashboard = re.search(
        r'<script type="application/json" id="dashboard-data">(.*?)<\/script>',
        pages["/dashboard"], re.S,
    )
    assert dashboard is not None
    assert json.loads(dashboard.group(1))["recent"][0]["messages"] == (
        "[Hidden in read-only judge view]"
    )
    assert not data["cache"].exists("prompt:" + prompt)

    # Existing administrator and verification credentials retain their original views.
    admin = client.get("/admin", headers=OWNER)
    assert admin.status_code == 200
    assert "New team" in admin.text
    assert "Private Person" in client.get("/dashboard", headers=OWNER).text
    legacy = {"X-Tomato-Judge-Token": JUDGE}
    assert "Private Person" in client.get("/dashboard", headers=legacy).text
    assert client.get("/admin", headers=legacy).status_code == 401
    assert client.get(f"/api/prompts/{prompt}", headers=legacy).json()["versions"][0][
        "template"
    ].startswith("Answer politely. alice@example.com")


def _snapshot(data):
    with psycopg.connect(data["url"]) as conn:
        tables = [
            row[0] for row in conn.execute(
                """
                SELECT tablename FROM pg_tables
                WHERE schemaname='public' ORDER BY tablename
                """
            ).fetchall()
        ]
        result = {}
        for table in tables:
            query = sql.SQL("SELECT row_to_json(t)::text FROM {} t").format(sql.Identifier(table))
            result[table] = sorted(row[0] for row in conn.execute(query).fetchall())
    return result


def _routes(app):
    found = []

    def visit(routes):
        for route in routes:
            path = getattr(route, "path", None)
            methods = getattr(route, "methods", None)
            if path and methods:
                for method in methods:
                    found.append((method, path))
            nested = getattr(route, "original_router", None)
            if nested is not None:
                visit(nested.routes)
            elif hasattr(route, "routes"):
                visit(route.routes)

    visit(app.routes)
    return found


@pytest.mark.parametrize("combined", [False, True])
def test_judge_cannot_write_or_access_other_routes(data, combined):
    client = TestClient(Combined() if combined else control_app, follow_redirects=False)
    team, prompt = data["team"], data["prompt"]
    before = _snapshot(data)
    redis_before = sorted(data["cache"].scan_iter())

    writes = [
        ("POST", "/admin/teams"),
        ("POST", f"/admin/teams/{team}/budget"),
        ("POST", f"/admin/teams/{team}/policy"),
        ("POST", f"/admin/teams/{team}/topics"),
        ("POST", f"/admin/teams/{team}/keys"),
        ("POST", "/admin/prompts/promote"),
        ("POST", "/api/prompts"),
        ("POST", f"/api/prompts/{prompt}/versions"),
        ("POST", f"/api/prompts/{prompt}/promote"),
        ("POST", "/api/eval/datasets"),
        ("POST", "/api/eval/runs"),
        ("POST", "/api/eval/team"),
        ("POST", "/api/eval/demo"),
        ("POST", "/api/eval/demo/refund"),
        ("POST", "/api/agent/refund"),
        ("POST", "/refund"),
        ("POST", "/v1/chat/completions"),
    ]
    for method, path in _routes(control_app) + _routes(gateway_app) + _routes(agent_app):
        if method not in {"GET", "HEAD", "OPTIONS"} and path not in {"/mcp", "/api/eval/mcp"}:
            path = re.sub(r"\{[^}]+\}", team, path)
            writes.append((method, path))
    for method in ("PUT", "PATCH", "DELETE", "POST", "OPTIONS"):
        writes.append((method, "/admin"))
        writes.append((method, "/dashboard"))

    for method, path in sorted(set(writes)):
        response = client.request(
            method, path, headers={**VIEWER, "X-HTTP-Method-Override": "GET"},
            json={"name": prompt, "version": 2, "message": "refund order 1001"},
        )
        assert response.status_code == 403, (method, path, response.status_code, response.text)
        assert response.json()["error"]["code"] == "judge_view_read_only"

    for path in (
        "/admin/teams/new", "/admin/", "/api/eval/demo", "/api/eval/demo/dashboard",
        "/api/eval/providers", "/docs", "/openapi.json", "/.env", "/secrets",
        "/api/agent/refund", "/v1/chat/completions",
    ):
        response = client.get(path, headers=VIEWER)
        assert response.status_code == 403, (path, response.status_code, response.text)

    assert _snapshot(data) == before
    assert sorted(data["cache"].scan_iter()) == redis_before


@pytest.mark.parametrize("app", [gateway_app, agent_app], ids=["gateway", "agent"])
def test_standalone_services_reject_judge_writes(app, monkeypatch):
    monkeypatch.setenv("TOMATO_JUDGE_VIEW_PASSWORD", VIEW)
    client = TestClient(app)
    for method, path in (
        ("POST", "/v1/chat/completions"), ("POST", "/refund"),
        ("GET", "/refund"), ("GET", "/openapi.json"),
    ):
        assert client.request(method, path, headers=VIEWER).status_code == 403
    assert client.get("/healthz", headers=VIEWER).status_code == 200


def test_judge_credential_cannot_be_reused_or_mixed(data, monkeypatch):
    client = TestClient(Combined())
    attempts = [
        {"X-Tomato-Admin-Token": VIEW},
        {"X-Tomato-Judge-Token": VIEW},
        {"Authorization": f"Bearer {VIEW}"},
        basic("admin", VIEW),
        basic("judge", "wrong-password"),
        basic("judge", ADMIN),
        basic("judge", JUDGE),
        {**VIEWER, "X-Tomato-Admin-Token": ADMIN},
        {**VIEWER, "X-Tomato-Judge-Token": JUDGE},
    ]
    for headers in attempts:
        assert client.get("/admin", headers=headers).status_code == 401
        assert client.post("/api/eval/team", headers=headers, json={}).status_code == 401

    duplicate = [
        ("Authorization", VIEWER["Authorization"]),
        ("Authorization", OWNER["Authorization"]),
    ]
    assert client.get("/admin", headers=duplicate).status_code == 401
    assert client.get(f"/admin?token={VIEW}").status_code == 401

    # Even an accidentally reused private credential cannot elevate the public login.
    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", VIEW)
    assert client.get("/admin", headers=basic("admin", VIEW)).status_code == 401
    assert client.get("/admin", headers=VIEWER).status_code == 401
    monkeypatch.setenv("TOMATO_ADMIN_TOKEN", ADMIN)
    monkeypatch.setenv("TOMATO_JUDGE_TOKEN", VIEW)
    assert client.get("/dashboard", headers={"X-Tomato-Judge-Token": VIEW}).status_code == 401
    monkeypatch.setenv("TOMATO_JUDGE_TOKEN", JUDGE)

    monkeypatch.setenv("TOMATO_JUDGE_VIEW_PASSWORD", "")
    assert client.get("/admin", headers=VIEWER).status_code == 401
    assert client.get("/admin", headers=OWNER).status_code == 200

    # An unprotected local control plane must still restrict judge requests.
    monkeypatch.setenv("TOMATO_JUDGE_VIEW_PASSWORD", VIEW)
    monkeypatch.delenv("TOMATO_ADMIN_TOKEN")
    monkeypatch.setenv("TOMATO_REQUIRE_ADMIN", "0")
    local = TestClient(control_app)
    assert local.get("/admin", headers=VIEWER).status_code == 200
    assert local.post("/admin/teams", headers=VIEWER, json={}).status_code == 403


def test_judge_login_enabled_without_configuration(data, monkeypatch):
    monkeypatch.delenv("TOMATO_JUDGE_VIEW_PASSWORD", raising=False)
    client = TestClient(Combined())
    response = client.get("/admin", headers=VIEWER)
    assert response.status_code == 200
    assert "Read-only judge view" in response.text
    assert client.get("/dashboard", headers=VIEWER).status_code == 200
    assert client.post("/admin/teams", headers=VIEWER, json={}).status_code == 403
    assert client.get("/admin", headers=OWNER).status_code == 200


def test_existing_admin_and_verification_writes_still_work(data):
    client = TestClient(control_app, follow_redirects=False)
    team, prompt = data["team"], data["prompt"]
    response = client.post(
        f"/admin/teams/{team}/policy",
        headers={**OWNER, "Content-Type": "application/json"},
        json={"policy": "fastest"},
    )
    assert response.status_code in {200, 303}, response.text
    response = client.post(
        f"/api/prompts/{prompt}/promote",
        headers={"X-Tomato-Judge-Token": JUDGE},
        json={"version": 2},
    )
    assert response.status_code == 200, response.text
    assert "fastest" in client.get("/admin", headers=VIEWER).text


def test_local_quick_start_configures_separate_judge_login(tmp_path):
    output = tmp_path / "local.env"
    result = subprocess.run(
        [sys.executable, str(ROOT / "scripts/init_local_env.py"), "--output", str(output)],
        cwd=ROOT, capture_output=True, text=True, check=True,
    )
    values = read_env(output)
    assert values["TOMATO_JUDGE_VIEW_PASSWORD"] == VIEW
    assert len({values["TOMATO_ADMIN_TOKEN"], values["TOMATO_JUDGE_TOKEN"], VIEW}) == 3
    assert values["TOMATO_ADMIN_TOKEN"] not in result.stdout
    assert values["TOMATO_JUDGE_TOKEN"] not in result.stdout
    assert output.stat().st_mode & 0o777 == 0o600

    compose = (ROOT / "docker-compose.yml").read_text()
    assert compose.count("      TOMATO_JUDGE_VIEW_PASSWORD: ") == 3
    assert "TOMATO_JUDGE_VIEW_PASSWORD" in (ROOT / "render.yaml").read_text()
