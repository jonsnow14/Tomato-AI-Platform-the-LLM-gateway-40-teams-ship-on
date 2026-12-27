"""Self-service, isolated demo sessions. This router never exposes admin or judge credentials."""

from __future__ import annotations

import asyncio
import json
import logging
import uuid
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse
from psycopg.types.json import Json

from shared import demo
from shared.auth import write_snapshot
from shared.keys import hash_key
from shared.prompts import publish_prompt
from shared.redis_client import command_client

log = logging.getLogger("control.demo")
router = APIRouter()


def _cleanup() -> list[str]:
    removed: list[str] = []
    with demo.connect() as conn:
        rows = conn.execute(
            """
            SELECT d.team_id, d.prompt_name, d.order_id, d.dataset_id
            FROM demo_sessions d
            WHERE d.expires_at < now() - interval '1 hour'
              AND NOT EXISTS (
                SELECT 1 FROM eval_runs r
                WHERE r.demo_team_id = d.team_id AND r.status IN ('pending', 'running')
              )
            ORDER BY d.expires_at
            LIMIT 10
            FOR UPDATE SKIP LOCKED
            """
        ).fetchall()
        for team, prompt, order, dataset in rows:
            keys = conn.execute(
                "SELECT key_hash, id::text FROM api_keys WHERE team_id = %s", (team,)
            ).fetchall()
            conn.execute(
                "DELETE FROM eval_results WHERE run_id IN (SELECT id FROM eval_runs WHERE demo_team_id=%s)",
                (team,),
            )
            conn.execute(
                "DELETE FROM eval_comparisons WHERE run_id IN (SELECT id FROM eval_runs WHERE demo_team_id=%s)",
                (team,),
            )
            conn.execute("DELETE FROM eval_runs WHERE demo_team_id=%s", (team,))
            conn.execute("DELETE FROM eval_cases WHERE dataset_id=%s", (dataset,))
            conn.execute(
                """DELETE FROM eval_datasets WHERE id=%s
                   AND NOT EXISTS (SELECT 1 FROM eval_runs WHERE dataset_id=%s)""",
                (dataset, dataset),
            )
            conn.execute(
                "DELETE FROM prompt_versions WHERE prompt_id IN (SELECT id FROM prompts WHERE name=%s)",
                (prompt,),
            )
            conn.execute("DELETE FROM prompts WHERE name=%s", (prompt,))
            conn.execute("DELETE FROM shadow_comparisons WHERE team_id=%s", (team,))
            conn.execute("DELETE FROM cache_entries WHERE team_id=%s", (team,))
            conn.execute("DELETE FROM traces WHERE team_id=%s", (team,))
            conn.execute("DELETE FROM api_keys WHERE team_id=%s", (team,))
            conn.execute("DELETE FROM orders WHERE id=%s", (order,))
            conn.execute("DELETE FROM demo_sessions WHERE team_id=%s", (team,))
            conn.execute("DELETE FROM teams WHERE id=%s", (team,))
            for key_hash, key_id in keys:
                removed.extend([f"apikey:{key_hash}", f"rpm:{key_id}"])
            removed.extend([
                f"prompt:{prompt}", f"budget:{team}:inr", f"budget:{team}:tokens",
                f"budget:{team}:window_start", f"inflight:{team}", f"demo:session:{team}",
                f"demo:refund:{team}",
            ])
    return removed


def _create() -> tuple[str, dict[str, Any]]:
    team = uuid.uuid4()
    key_id = uuid.uuid4()
    prompt_id = uuid.uuid4()
    dataset = uuid.uuid4()
    key = demo.new_key()
    prompt = "demo-" + team.hex
    order = "demo-" + team.hex
    with demo.connect() as conn:
        conn.execute(
            """INSERT INTO teams (id,name,rpm,budget_inr,budget_tokens,blocked_topics,policy)
               VALUES (%s,%s,30,100,100000,'{}','best_quality')""",
            (team, "demo-" + team.hex),
        )
        conn.execute(
            "INSERT INTO api_keys (id,team_id,key_hash,rpm) VALUES (%s,%s,%s,30)",
            (key_id, team, hash_key(key)),
        )
        conn.execute(
            "INSERT INTO prompts (id,name,team_id) VALUES (%s,%s,%s)",
            (prompt_id, prompt, team),
        )
        conn.execute(
            """INSERT INTO prompt_versions (id,prompt_id,version,template,status)
               VALUES (%s,%s,1,'Answer briefly: {{word}}','active'),
                      (%s,%s,2,'Answer with one word: {{word}}','draft')""",
            (uuid.uuid4(), prompt_id, uuid.uuid4(), prompt_id),
        )
        conn.execute("INSERT INTO eval_datasets (id,name) VALUES (%s,%s)", (dataset, prompt))
        conn.execute(
            "INSERT INTO eval_cases (id,dataset_id,position,variables,expected) VALUES (%s,%s,0,%s,'pong')",
            (uuid.uuid4(), dataset, Json({"word": "pong"})),
        )
        conn.execute(
            """INSERT INTO orders (id,customer_name,phone,email,amount_inr,status,refundable)
               VALUES (%s,'Demo customer','','',499.00,'delivered',true)""",
            (order,),
        )
        conn.execute(
            """INSERT INTO demo_sessions (team_id,prompt_name,order_id,dataset_id,expires_at)
               VALUES (%s,%s,%s,%s,now() + interval '24 hours')""",
            (team, prompt, order, dataset),
        )
    snapshot = {
        "team_id": str(team),
        "key_id": str(key_id),
        "rpm": 30,
        "policy": "best_quality",
        "blocked_topics": [],
        "budget_inr": "100",
        "budget_tokens": 100000,
        "budget_refill": False,
        "pinned_prompt": "",
        "cache_enabled": True,
        "cache_ttl_seconds": 600,
        "cache_threshold": "0.97",
    }
    return key, snapshot


async def _body(request: Request) -> dict[str, Any] | None:
    raw = bytearray()
    async for chunk in request.stream():
        raw.extend(chunk)
        if len(raw) > 8192:
            return None
    if not raw:
        return {}
    try:
        value = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None
    return value if isinstance(value, dict) else None


async def _session(request: Request) -> tuple[str, dict[str, Any]] | JSONResponse:
    if not demo.enabled():
        return demo.error(404, "Public demo is disabled", "demo_disabled")
    token = demo.demo_token(request.headers.get("authorization"))
    if not token:
        return demo.error(401, "A demo bearer key is required", "invalid_api_key")
    try:
        session = await asyncio.to_thread(demo.lookup, token)
    except Exception:
        return demo.error(503, "Demo storage is unavailable", "demo_unavailable")
    if session is None:
        return demo.error(401, "Demo key is invalid or expired", "invalid_api_key")
    limited = await demo.request_limit(session["team_id"])
    if limited is not None:
        return limited
    return token, session


def _json(value: Any, status: int = 200) -> JSONResponse:
    return JSONResponse(
        value,
        status_code=status,
        headers={"Cache-Control": "no-store", "X-Tomato-Provider-Mode": "mock"},
    )


@router.post("/api/eval/demo")
async def create_session() -> JSONResponse:
    if not demo.enabled():
        return demo.error(404, "Public demo is disabled", "demo_disabled")
    limited = await demo.limit([
        demo.window("create", 60, 3),
        demo.window("create", 86400, 40),
    ])
    if limited is not None:
        return limited
    try:
        try:
            removed = await asyncio.to_thread(_cleanup)
            if removed:
                await command_client().delete(*removed)
        except Exception as exc:
            log.warning("demo cleanup failed (%s)", exc.__class__.__name__)
        key, snapshot = await asyncio.to_thread(_create)
        await write_snapshot(hash_key(key), snapshot)
        session = await asyncio.to_thread(demo.lookup, key)
        if session is None:
            raise RuntimeError("demo session missing")
        await publish_prompt(session["prompt"])
    except Exception as exc:
        log.warning("demo creation failed (%s)", exc.__class__.__name__)
        return demo.error(503, "Could not create a demo session", "demo_unavailable")
    return _json({
        "api_key": key,
        **session,
        "provider_mode": "mock",
        "notice": "This isolated demo uses a deterministic mock provider, not a live model.",
    })


def _add_version(name: str, template: str) -> int | None:
    with demo.connect() as conn:
        row = conn.execute("SELECT id FROM prompts WHERE name=%s FOR UPDATE", (name,)).fetchone()
        if row is None:
            return None
        count = conn.execute(
            "SELECT COALESCE(MAX(version),0) FROM prompt_versions WHERE prompt_id=%s", (row[0],)
        ).fetchone()
        version = int(count[0]) + 1 if count else 1
        if version > 5:
            return None
        conn.execute(
            "INSERT INTO prompt_versions (id,prompt_id,version,template,status) VALUES (%s,%s,%s,%s,'draft')",
            (uuid.uuid4(), row[0], version, template),
        )
        return version


def _queue(session: dict[str, Any]) -> str | None:
    team = session["team_id"]
    with demo.connect() as conn:
        conn.execute("SELECT team_id FROM demo_sessions WHERE team_id=%s FOR UPDATE", (team,))
        row = conn.execute("SELECT count(*) FROM eval_runs WHERE demo_team_id=%s", (team,)).fetchone()
        if row and row[0] >= 2:
            return None
        run = uuid.uuid4()
        conn.execute(
            """INSERT INTO eval_runs
               (id,dataset_id,prompt_name,version_a,version_b,model_a,model_b,status,judge_mock,demo_team_id)
               VALUES (%s,%s,%s,1,2,'grok-4.7','openai/gpt-oss-20b','pending',true,%s)""",
            (run, session["dataset_id"], session["prompt"], team),
        )
        return str(run)


def _runs(team: str) -> list[Any]:
    from control.prompts import _run_view

    with demo.connect() as conn:
        ids = [r[0] for r in conn.execute(
            "SELECT id FROM eval_runs WHERE demo_team_id=%s ORDER BY created_at", (team,)
        ).fetchall()]
    return [_run_view(i) for i in ids]


def _dashboard(team: str) -> dict[str, Any]:
    with demo.connect() as conn:
        stats = conn.execute(
            """SELECT count(*),
                      count(*) FILTER (WHERE status='error'),
                      count(*) FILTER (WHERE cache_hit),
                      COALESCE(sum(inr),0),
                      COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY latency_ms),0),
                      COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms),0)
               FROM traces WHERE team_id=%s""",
            (team,),
        ).fetchone()
        rows = conn.execute(
            """SELECT request_id::text, provider, outbound_model, status, latency_ms,
                      prompt_tokens, completion_tokens, inr, cache_hit, fallback_from, pii_redactions
               FROM traces WHERE team_id=%s ORDER BY created_at DESC LIMIT 50""",
            (team,),
        ).fetchall()
    assert stats is not None
    names = (
        "request_id", "provider", "model", "status", "latency_ms", "prompt_tokens",
        "completion_tokens", "inr", "cache_hit", "fallback_from", "pii_redactions",
    )
    traces = []
    for row in rows:
        item = dict(zip(names, row))
        item["inr"] = str(item["inr"])
        traces.append(item)
    return {
        "team_id": team,
        "provider_mode": "mock",
        "requests": stats[0],
        "errors": stats[1],
        "cache_hits": stats[2],
        "spend_inr": str(stats[3]),
        "p50_latency_ms": float(stats[4]),
        "p95_latency_ms": float(stats[5]),
        "traces": traces,
    }


@router.api_route("/api/eval/demo/{action:path}", methods=["GET", "POST"])
async def operate(action: str, request: Request) -> JSONResponse:
    auth = await _session(request)
    if isinstance(auth, JSONResponse):
        return auth
    token, session = auth
    method = request.method
    try:
        from control import prompts

        if method == "GET" and action == "prompt":
            response = await prompts.get_prompt(session["prompt"])
            return _json(json.loads(bytes(response.body)), response.status_code)
        if method == "GET" and action == "evals":
            return _json({"runs": await asyncio.to_thread(_runs, session["team_id"])})
        if method == "GET" and action == "dashboard":
            return _json(await asyncio.to_thread(_dashboard, session["team_id"]))
        if method != "POST":
            return demo.error(404, "Unknown demo operation")
        body = await _body(request)
        if body is None:
            return demo.error(400, "Expected a JSON object of at most 8 KiB")
        if action == "prompt/versions":
            template = body.get("template")
            if not isinstance(template, str) or not template.strip() or len(template) > 2000:
                return demo.error(400, "template must contain 1 to 2000 characters")
            version = await asyncio.to_thread(_add_version, session["prompt"], template)
            if version is None:
                return demo.error(429, "A demo prompt can have at most five versions")
            await publish_prompt(session["prompt"])
            return _json({"name": session["prompt"], "version": version, "status": "draft"})
        if action == "prompt/promote":
            version = body.get("version")
            if not isinstance(version, int) or isinstance(version, bool) or version < 1:
                return demo.error(400, "version must be a positive integer")
            found = await asyncio.to_thread(prompts._promote, session["prompt"], version)
            if not found:
                return demo.error(404, "Prompt version not found")
            await publish_prompt(session["prompt"])
            return _json({"name": session["prompt"], "active": version})
        if action == "evals":
            run = await asyncio.to_thread(_queue, session)
            if run is None:
                return demo.error(429, "A demo session can run at most two evaluations")
            from shared.wakeup import notify

            notify("evals")
            return _json({"id": run, "status": "pending", "provider_mode": "mock"})
        if action == "refund":
            from agent.loop import RefundError, decide
            from shared.providers import judge_mode

            limited = await demo.limit([("demo:refund:" + session["team_id"], 3, 172800)])
            if limited is not None:
                return limited
            mock = judge_mode.set(True)
            context = demo.demo_agent.set((token, session["team_id"], session["order_id"]))
            scenario = str(body.get("scenario") or "eligible").strip().lower()
            if scenario not in {"eligible", "ineligible"}:
                return demo.error(400, "scenario must be eligible or ineligible")
            prompt_msg = (
                "Please refund order 1001"
                if scenario == "eligible"
                else "Please refund order 9999 (ineligible check)"
            )
            scenario_context = demo.demo_ineligible_refund.set(scenario == "ineligible")
            try:
                decision = await decide(prompt_msg)
            except RefundError:
                return demo.error(502, "Demo refund failed", "refund_failed")
            finally:
                demo.demo_ineligible_refund.reset(scenario_context)
                demo.demo_agent.reset(context)
                judge_mode.reset(mock)
            return _json({"decision": decision, "provider_mode": "mock"})
        return demo.error(404, "Unknown demo operation")
    except Exception as exc:
        log.warning("demo operation failed (%s)", exc.__class__.__name__)
        return demo.error(503, "Demo operation is temporarily unavailable", "demo_unavailable")


@router.get("/api/eval/demo", response_class=HTMLResponse)
async def demo_page() -> HTMLResponse:
    if not demo.enabled():
        return HTMLResponse("Public demo is disabled.", status_code=404)
    from pathlib import Path

    return HTMLResponse(
        Path(__file__).with_name("demo.html").read_text(encoding="utf-8"),
        headers={
            "Cache-Control": "no-store",
            "Content-Security-Policy": (
                "default-src 'none'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; "
                "connect-src 'self'; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
            ),
            "Referrer-Policy": "no-referrer",
            "X-Content-Type-Options": "nosniff",
        },
    )
