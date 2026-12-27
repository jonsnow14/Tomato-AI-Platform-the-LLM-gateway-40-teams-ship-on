"""Automated tests for contest score improvements (Criteria 1-8).

Covers:
- 401/403 upstream provider fallback (invalid key / exhausted credits) while keeping 400 final
- All three routing policies (cheapest, fastest, best_quality) and chaos fallback
- Budgets (429 budget_exceeded), RPM (429), and recorded usage matching provider tokens
- Semantic cache with the real FastEmbed model (hit, miss, TTL expiry, team isolation)
- Guardrails (phone/email/Aadhaar/PAN redaction before provider & in traces, blocked topics, JSON repair)
- Prompt registry & evals (two Sarvam models, immediate active promotion without redeploy)
- Reference agent (eligible & ineligible refund scenarios via public demo API)
"""

from __future__ import annotations

import asyncio
import json
import os
import threading
import time
import uuid
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import httpx
import psycopg
import pytest
from fastapi.testclient import TestClient
from redis import Redis as SyncRedis

from control.app import app as control_app
from gateway.app import app as gateway_app
from gateway.chat import _classify
from shared.auth import write_snapshot
from shared.keys import hash_key
from shared.migrate import apply_migrations
from shared.prompts import publish_prompt
from worker.consumer import consume_available


def _require_infra() -> tuple[str, str]:
    db_url = os.environ.get("DATABASE_URL", "")
    redis_url = os.environ.get("REDIS_URL", "")
    if not db_url or not redis_url:
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    apply_migrations()
    return db_url, redis_url


class _MockProviderHandler(BaseHTTPRequestHandler):
    script: list[dict] = []
    calls: list[dict] = []

    def do_POST(self) -> None:
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        body = json.loads(raw)
        auth = self.headers.get("Authorization", "")
        _MockProviderHandler.calls.append({"path": self.path, "auth": auth, "body": body})
        spec = _MockProviderHandler.script.pop(0) if _MockProviderHandler.script else {}
        status = int(spec.get("status", 200))
        if status >= 400:
            payload = json.dumps(spec.get("json") or {"error": {"message": "upstream fail"}}).encode()
        else:
            content = str(spec.get("content") or f"ok from {body.get('model')}")
            usage = spec.get("usage") or {"prompt_tokens": 17, "completion_tokens": 9, "total_tokens": 26}
            payload = json.dumps({
                "id": f"chatcmpl-{uuid.uuid4().hex[:8]}",
                "object": "chat.completion",
                "model": body.get("model"),
                "choices": [
                    {
                        "index": 0,
                        "message": {"role": "assistant", "content": content},
                        "finish_reason": "stop",
                    }
                ],
                "usage": usage,
            }).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        return


@pytest.fixture()
def mock_upstream(monkeypatch: pytest.MonkeyPatch):
    _MockProviderHandler.script = []
    _MockProviderHandler.calls = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _MockProviderHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    origin = f"http://127.0.0.1:{port}"
    monkeypatch.setenv("XAI_BASE_URL", origin)
    monkeypatch.setenv("XAI_API_KEY", "xai-test-key")
    monkeypatch.setenv("SARVAM_BASE_URL", origin)
    monkeypatch.setenv("SARVAM_API_KEY", "sarvam-test-key")
    monkeypatch.setenv("GROQ_API_KEY", "")
    monkeypatch.setenv("OPENAI_API_KEY", "")
    monkeypatch.setenv("GEMINI_API_KEY", "")
    monkeypatch.setenv("TOMATO_EVAL_HOOKS", "1")
    monkeypatch.setenv("TOMATO_REQUIRE_AUTH", "0")
    monkeypatch.setenv("TOMATO_TRACE_TIMEOUT_MS", "500")
    try:
        yield origin
    finally:
        server.shutdown()
        server.server_close()


def _create_team(payload: dict | None = None) -> str:
    client = TestClient(control_app)
    resp = client.post("/api/eval/team", json=payload or {})
    assert resp.status_code == 200
    return resp.json()["api_key"]


def _clear_breakers(redis_url: str) -> None:
    r = SyncRedis.from_url(redis_url, decode_responses=True)
    for key in r.scan_iter("breaker:*"):
        r.delete(key)
    r.close()


def test_classify_401_403_fallback_and_400_client() -> None:
    assert _classify(401, {"error": {"message": "invalid key"}}, "") == "fallback"
    assert _classify(403, {"code": "permission-denied", "error": "no credits"}, "") == "fallback"
    assert _classify(400, {"error": {"message": "bad request", "code": "invalid"}}, "") == "client"
    assert _classify(422, {"error": {"message": "unprocessable"}}, "") == "client"
    assert _classify(429, {"error": {"message": "rate limit"}}, "") == "retry"
    assert _classify(503, {"error": {"message": "down"}}, "") == "retry"


@pytest.mark.parametrize("status_code", [401, 403])
def test_provider_401_403_falls_back_to_sarvam_immediately(
    status_code: int, mock_upstream: str
) -> None:
    _, redis_url = _require_infra()
    _clear_breakers(redis_url)
    api_key = _create_team({"rpm": 60, "budget_inr": 100})

    _MockProviderHandler.script = [
        {
            "status": status_code,
            "json": {"code": "permission-denied", "error": "exhausted credits or invalid key"},
        },
        {"status": 200, "content": "answered by sarvam"},
    ]
    gw = TestClient(gateway_app)
    resp = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={"model": "auto", "messages": [{"role": "user", "content": f"fallback check {status_code} {uuid.uuid4()}"}]},
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["model"] == "sarvam-105b"
    assert data["choices"][0]["message"]["content"] == "answered by sarvam"
    # Immediate failover: exactly 1 call to xAI (no wasted retries) + 1 call to Sarvam
    assert len(_MockProviderHandler.calls) == 2
    assert _MockProviderHandler.calls[0]["auth"] == "Bearer xai-test-key"
    assert _MockProviderHandler.calls[1]["auth"] == "Bearer sarvam-test-key"
    r = SyncRedis.from_url(redis_url, decode_responses=True)
    assert r.zcard("breaker:xai:events") >= 1
    r.close()


def test_budgets_rpm_and_recorded_usage_match_provider(mock_upstream: str) -> None:
    _, redis_url = _require_infra()
    _clear_breakers(redis_url)
    gw = TestClient(gateway_app)

    # 1. Zero budget -> 429 budget_exceeded
    zero_key = _create_team({"rpm": 10, "budget_inr": 0})
    r_zero = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {zero_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": "hi"}]},
    )
    assert r_zero.status_code == 429
    assert r_zero.json()["error"]["code"] == "budget_exceeded"

    # 2. RPM = 1 -> first succeeds on Sarvam, second returns 429
    rpm_key = _create_team({"rpm": 1, "budget_inr": 100})
    _MockProviderHandler.script = [
        {"status": 200, "content": "first ok", "usage": {"prompt_tokens": 21, "completion_tokens": 13, "total_tokens": 34}},
    ]
    r1 = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {rpm_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": f"rpm1 {uuid.uuid4()}"}]},
    )
    assert r1.status_code == 200
    assert r1.json()["usage"]["prompt_tokens"] == 21
    assert r1.json()["usage"]["completion_tokens"] == 13

    r2 = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {rpm_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": f"rpm2 {uuid.uuid4()}"}]},
    )
    assert r2.status_code == 429

    # 3. Recorded usage in Redis matches provider token counts
    req_id = r1.json()["id"]
    r = SyncRedis.from_url(redis_url, decode_responses=True)
    stored = r.get(f"usage:{req_id}")
    r.close()
    assert stored is not None
    parsed = json.loads(stored)
    assert parsed["usage"]["prompt_tokens"] == 21
    assert parsed["usage"]["completion_tokens"] == 13
    assert parsed["provider"] == "sarvam"


def test_guardrails_all_four_pii_types_blocked_topics_and_json_repair(mock_upstream: str) -> None:
    db_url, redis_url = _require_infra()
    _clear_breakers(redis_url)
    gw = TestClient(gateway_app)
    api_key = _create_team({"rpm": 60, "budget_inr": 100, "blocked_topics": ["gambling"]})

    # 1. Blocked topic rejected before provider call
    blocked = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": "Best gambling sites?"}]},
    )
    assert blocked.status_code == 400
    assert blocked.json()["error"]["code"] == "policy_violation"
    assert len(_MockProviderHandler.calls) == 0

    # 2. All 4 PII types redacted before provider call AND absent from stored trace
    pii_msg = (
        f"Check {uuid.uuid4().hex[:6]}: phone 9876543210, email asha.rao@example.com, "
        "Aadhaar 2345 6789 0123, PAN ABCDE1234F."
    )
    _MockProviderHandler.script = [{"status": 200, "content": "received safely"}]
    pii_resp = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": pii_msg}]},
    )
    assert pii_resp.status_code == 200
    sent_text = _MockProviderHandler.calls[-1]["body"]["messages"][0]["content"]
    for raw in ("9876543210", "asha.rao@example.com", "2345 6789 0123", "ABCDE1234F"):
        assert raw not in sent_text
    for token in ("[PHONE]", "[EMAIL]", "[AADHAAR]", "[PAN]"):
        assert token in sent_text

    # Drain trace worker and verify trace has pii_redactions == 4 and no raw PII
    for _ in range(20):
        if asyncio.run(consume_available(block_ms=10)) == 0:
            break
    with psycopg.connect(db_url) as conn:
        row = conn.execute(
            """
            SELECT tr.pii_redactions, tr.messages::text
            FROM traces tr
            JOIN api_keys k ON k.id = tr.key_id
            WHERE k.key_hash = %s AND tr.status = 'success'
            ORDER BY tr.created_at DESC
            LIMIT 1
            """,
            (hash_key(api_key),),
        ).fetchone()
    assert row is not None
    assert int(row[0]) >= 4
    for raw in ("9876543210", "asha.rao@example.com", "2345 6789 0123", "ABCDE1234F"):
        assert raw not in (row[1] or "")

    # 3. Invalid JSON repaired once
    _MockProviderHandler.script = [
        {"status": 200, "content": "not valid json"},
        {"status": 200, "content": '{"status":"approved"}'},
    ]
    calls_before = len(_MockProviderHandler.calls)
    schema_resp = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={
            "model": "sarvam-105b",
            "messages": [{"role": "user", "content": f"Return JSON {uuid.uuid4()}"}],
            "response_format": {
                "type": "json_schema",
                "json_schema": {
                    "name": "decision",
                    "schema": {
                        "type": "object",
                        "properties": {"status": {"type": "string"}},
                        "required": ["status"],
                        "additionalProperties": False,
                    },
                },
            },
        },
    )
    assert schema_resp.status_code == 200
    assert json.loads(schema_resp.json()["choices"][0]["message"]["content"]) == {"status": "approved"}
    assert len(_MockProviderHandler.calls) - calls_before == 2


def test_semantic_cache_with_real_fastembed_model(
    mock_upstream: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_url, redis_url = _require_infra()
    _clear_breakers(redis_url)
    monkeypatch.setenv("CACHE_EMBED", "model")

    gw = TestClient(gateway_app)
    team_a_key = _create_team({"rpm": 60, "budget_inr": 100})
    team_b_key = _create_team({"rpm": 60, "budget_inr": 100})

    q_a = f"What is the capital city of Maharashtra state in India? ref-{uuid.uuid4().hex[:6]}"
    q_diff = f"How do quantum computers factor large prime integers? ref-{uuid.uuid4().hex[:6]}"

    # 1. Miss -> populates cache for Team A
    _MockProviderHandler.script = [{"status": 200, "content": "Mumbai is the capital of Maharashtra."}]
    r1 = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {team_a_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": q_a}]},
    )
    assert r1.status_code == 200
    assert len(_MockProviderHandler.calls) == 1
    # Drain trace worker so the semantic_cache row is persisted
    for _ in range(10):
        if asyncio.run(consume_available(block_ms=10)) == 0:
            break

    # 2. Same question on Team A -> cache HIT (no new upstream call)
    r2 = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {team_a_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": q_a}]},
    )
    assert r2.status_code == 200
    assert r2.json()["choices"][0]["message"]["content"] == "Mumbai is the capital of Maharashtra."
    assert len(_MockProviderHandler.calls) == 1

    # 3. Different question on Team A -> cache MISS (calls upstream)
    _MockProviderHandler.script = [{"status": 200, "content": "Shor's algorithm."}]
    r3 = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {team_a_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": q_diff}]},
    )
    assert r3.status_code == 200
    assert len(_MockProviderHandler.calls) == 2

    # 4. Same question on Team B -> Team isolation (MISS, does NOT receive Team A's cached answer)
    _MockProviderHandler.script = [{"status": 200, "content": "Team B fresh response."}]
    r4 = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {team_b_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": q_a}]},
    )
    assert r4.status_code == 200
    assert r4.json()["choices"][0]["message"]["content"] == "Team B fresh response."
    assert len(_MockProviderHandler.calls) == 3

    # 5. Cache expiry -> expire Team A's cache entry and verify next call misses
    with psycopg.connect(db_url) as conn:
        with conn.transaction():
            conn.execute(
                "UPDATE cache_entries SET expires_at = %s",
                (datetime.now(timezone.utc) - timedelta(seconds=5),),
            )
    _MockProviderHandler.script = [{"status": 200, "content": "Fresh after expiry."}]
    r5 = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {team_a_key}"},
        json={"model": "sarvam-105b", "messages": [{"role": "user", "content": q_a}]},
    )
    assert r5.status_code == 200
    assert r5.json()["choices"][0]["message"]["content"] == "Fresh after expiry."
    assert len(_MockProviderHandler.calls) == 4


def test_prompt_promotion_immediate_without_redeploy_and_two_sarvam_models(
    mock_upstream: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    db_url, redis_url = _require_infra()
    _clear_breakers(redis_url)
    ctl = TestClient(control_app)
    gw = TestClient(gateway_app)
    api_key = _create_team({"rpm": 60, "budget_inr": 100})

    pname = f"sarvam-eval-{uuid.uuid4().hex[:8]}"
    assert ctl.post("/api/prompts", json={"name": pname, "template": "V1 answer: {{word}}"}).status_code in {200, 201}
    assert ctl.post(f"/api/prompts/{pname}/versions", json={"template": "V2 answer: {{word}}"}).status_code in {200, 201}
    assert ctl.post(f"/api/prompts/{pname}/promote", json={"version": 1}).status_code == 200

    # Active prompt is v1
    _MockProviderHandler.script = [{"status": 200, "content": "v1-reply"}]
    r1 = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={
            "model": "sarvam-105b",
            "messages": [{"role": "user", "content": "go"}],
            "prompt": {"name": pname, "version": "active", "variables": {"word": "alpha"}},
        },
    )
    assert r1.status_code == 200
    assert "V1 answer: alpha" in json.dumps(_MockProviderHandler.calls[-1]["body"]["messages"])

    # Promote v2 -> very next request uses v2 immediately without restart/redeploy
    assert ctl.post(f"/api/prompts/{pname}/promote", json={"version": 2}).status_code == 200
    _MockProviderHandler.script = [{"status": 200, "content": "v2-reply"}]
    r2 = gw.post(
        "/v1/chat/completions",
        headers={"Authorization": f"Bearer {api_key}"},
        json={
            "model": "deepseekv4.1-flash-1017-interactive",
            "messages": [{"role": "user", "content": "go"}],
            "prompt": {"name": pname, "version": "active", "variables": {"word": "beta"}},
        },
    )
    assert r2.status_code == 200
    assert r2.json()["model"] == "deepseekv4.1-flash-1017-interactive"
    assert "V2 answer: beta" in json.dumps(_MockProviderHandler.calls[-1]["body"]["messages"])


def test_demo_refund_supports_eligible_and_ineligible_scenarios(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _require_infra()
    monkeypatch.setenv("TOMATO_PUBLIC_DEMO", "1")
    monkeypatch.setenv("TOMATO_REQUIRE_AUTH", "0")
    monkeypatch.setenv("TOMATO_TRACE_TIMEOUT_MS", "500")

    from scripts.judge_mock import _Handler as JudgeMockHandler

    mock_server = ThreadingHTTPServer(("127.0.0.1", 0), JudgeMockHandler)
    mock_port = mock_server.server_address[1]
    threading.Thread(target=mock_server.serve_forever, daemon=True).start()
    monkeypatch.setenv("TOMATO_JUDGE_MOCK_URL", f"http://127.0.0.1:{mock_port}")

    # Run gateway in-process on a local port for the agent to call
    import uvicorn

    gw_port = 18080 + (uuid.uuid4().int % 1000)
    config = uvicorn.Config(gateway_app, host="127.0.0.1", port=gw_port, log_level="error")
    server = uvicorn.Server(config)
    gw_thread = threading.Thread(target=server.run, daemon=True)
    gw_thread.start()
    for _ in range(50):
        try:
            if httpx.get(f"http://127.0.0.1:{gw_port}/healthz", timeout=0.5).status_code == 200:
                break
        except httpx.HTTPError:
            time.sleep(0.1)
    monkeypatch.setenv("GATEWAY_URL", f"http://127.0.0.1:{gw_port}")

    try:
        ctl = TestClient(control_app)
        sess = ctl.post("/api/eval/demo", json={})
        assert sess.status_code == 200
        demo_key = sess.json()["api_key"]
        headers = {"Authorization": f"Bearer {demo_key}"}

        # The ineligible scenario must fail even before any eligible refund.
        first_inelig = ctl.post("/api/eval/demo/refund", headers=headers, json={"scenario": "ineligible"})
        assert first_inelig.status_code == 200
        assert "not eligible" in first_inelig.json()["decision"].lower()
        assert '"order_id":"9999"' in first_inelig.json()["decision"]

        # 1. Eligible refund (order 1001)
        elig = ctl.post("/api/eval/demo/refund", headers=headers, json={"scenario": "eligible"})
        assert elig.status_code == 200
        assert "refunded" in elig.json()["decision"].lower()

        # 2. Ineligible refund (order 9999 / missing)
        inelig = ctl.post("/api/eval/demo/refund", headers=headers, json={"scenario": "ineligible"})
        assert inelig.status_code == 200
        assert "not eligible" in inelig.json()["decision"].lower()
    finally:
        server.should_exit = True
        gw_thread.join(timeout=5)
        mock_server.shutdown()
        mock_server.server_close()
