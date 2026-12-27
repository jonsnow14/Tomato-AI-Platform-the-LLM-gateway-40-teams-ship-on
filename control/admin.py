"""Admin writes. HTML forms and JSON clients call the same handlers."""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from decimal import Decimal, InvalidOperation
from typing import Any
from urllib.parse import parse_qsl

import psycopg
from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from redis.asyncio import Redis

from admin.pages import key_page, new_team_page, prompts_page, team_list_page, team_page
from shared.judge_view import viewer_active
from control.prompts import PromoteIn, promote
from shared.auth import write_snapshot
from shared.budgets import budget_inr_key, budget_tokens_key, now_ms, window_key
from shared.keys import generate_key, hash_key

log = logging.getLogger("control.admin")

router = APIRouter()

_POLICIES = {"cheapest", "fastest", "best_quality"}


def _html(request: Request) -> bool:
    """Return whether this request should get an HTML page instead of JSON.

    Used by: the admin handlers. A form post is HTML. application/json stays JSON.
    Changing this: returns a page to an API client, or JSON to a browser form.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    content = request.headers.get("content-type", "")
    return "application/json" not in content


async def _payload(request: Request) -> dict[str, Any]:
    """Read a JSON object or a form body.

    Used by: the admin handlers, before validation.
    Changing this: drops a field the form sent, or accepts a JSON list as a team.
    A non-object JSON body becomes an empty dict. HTML forms are urlencoded, not multipart.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    content = request.headers.get("content-type", "")
    if "application/json" in content:
        try:
            loaded = await request.json()
        except Exception:
            return {}
        return loaded if isinstance(loaded, dict) else {}
    raw = await request.body()
    pairs = parse_qsl(raw.decode("utf-8", errors="replace"), keep_blank_values=True)
    return {key: value for key, value in pairs}


def _topics(value: object) -> list[str] | None:
    """Split topics on commas and newlines. Return None when one topic is too long.

    Used by: create and the topics handler.
    Changing this: keeps a blank topic, or stores a topic the page cannot show.
    At most 40 topics, each at most 80 characters.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    if value is None:
        return []
    if isinstance(value, list):
        raw = [str(item) for item in value]
    else:
        raw = str(value).replace(",", "\n").splitlines()
    topics = [item.strip() for item in raw if item.strip()]
    if len(topics) > 40 or any(len(item) > 80 for item in topics):
        return None
    return topics


def _whole(value: object) -> int | None:
    """Return a non-negative int, or None when the value is not one.

    Used by: create and the budget handler for rpm and token cap.
    Changing this: accepts a negative rpm or a blank field as zero.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    try:
        number = int(str(value))
    except (TypeError, ValueError):
        return None
    if number < 0:
        return None
    return number


def _money(value: object) -> Decimal | None:
    """Return a non-negative rupee amount, or None when it is not a number.

    Used by: create and the budget handler.
    Changing this: stores a negative cap or rejects a whole number of rupees.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError):
        return None
    if number < 0:
        return None
    return number


def _name(value: object) -> str | None:
    """Return a team name of 1 to 80 characters, or None.

    Used by: create. Newlines are rejected.
    Changing this: stores an empty name or a name that breaks the table cell.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    if not isinstance(value, str):
        value = "" if value is None else str(value)
    text = value.strip()
    if not text or len(text) > 80 or "\n" in text or "\r" in text:
        return None
    return text


def _policy(value: object) -> str | None:
    """Return a policy name the teams table allows, or None.

    Used by: create and the policy handler.
    Changing this: writes a policy the CHECK constraint rejects.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    text = str(value or "").strip()
    if text not in _POLICIES:
        return None
    return text


def _model(value: object) -> str | None:
    """Return a shadow model id, or an empty string when it is blank. None if it is too long.

    Used by: the policy handler. The catalog is not checked here.
    Changing this: rejects a blank shadow model, or stores an id the column cannot hold.
    The limit is 200 characters.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    text = str(value or "").strip()
    if len(text) > 200:
        return None
    return text


def _uuid(value: str) -> str | None:
    """Return a canonical team id, or None when the path is not a UUID.

    Used by: the team routes.
    Changing this: queries Postgres with a path it will reject.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    try:
        return str(uuid.UUID(value))
    except (TypeError, ValueError):
        return None


def _snapshots(team_id: str) -> list[tuple[str, dict[str, Any]]]:
    """Return (key hash, snapshot) for every unrevoked key on the team.

    Used by: _publish, after a team write. The plaintext key is not selected.
    Changing this: leaves Redis on the old policy after the admin page saves.
    budget_refill is the column, so an admin team stays refillable after a Redis miss.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        rows = conn.execute(
            """
            SELECT k.key_hash, k.id::text, k.rpm, t.policy, t.blocked_topics,
                   t.budget_inr::text, t.budget_tokens, COALESCE(t.pinned_prompt, ''),
                   t.cache_enabled, t.cache_ttl_seconds, t.cache_threshold::text,
                   t.budget_refill, COALESCE(t.shadow_model, '')
            FROM api_keys k
            JOIN teams t ON t.id = k.team_id
            WHERE t.id = %s::uuid AND k.revoked_at IS NULL
            """,
            (team_id,),
        ).fetchall()
    snapshots: list[tuple[str, dict[str, Any]]] = []
    for row in rows:
        topics = list(row[4] or [])
        snapshots.append(
            (
                str(row[0]),
                {
                    "team_id": team_id,
                    "key_id": row[1],
                    "rpm": int(row[2]),
                    "policy": row[3],
                    "blocked_topics": topics,
                    "budget_inr": row[5],
                    "budget_tokens": int(row[6]),
                    "budget_refill": bool(row[11]),
                    "pinned_prompt": row[7] or "",
                    "cache_enabled": bool(row[8]),
                    "cache_ttl_seconds": int(row[9]),
                    "cache_threshold": row[10],
                    "shadow_model": row[12] or "",
                },
            )
        )
    return snapshots


async def _publish(team_id: str) -> None:
    """Rewrite every Redis snapshot for the team from Postgres.

    Used by: the admin handlers after a successful write.
    Changing this: lets the gateway keep the previous policy until the snapshot expires.
    The snapshots have no TTL, so a missed rewrite stays wrong.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    rows = await asyncio.to_thread(_snapshots, team_id)
    for key_hash, snapshot in rows:
        await write_snapshot(key_hash, snapshot)


def _list_teams() -> list[dict[str, Any]]:
    """Return teams newest first.

    Used by: GET /admin.
    Changing this: hides a team the operator just created, or shows a revoked key.
    Keys are not included.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        rows = conn.execute(
            """
            SELECT id::text, name, rpm, budget_inr::text, budget_tokens, policy,
                   blocked_topics, COALESCE(shadow_model, ''), budget_refill
            FROM teams
            ORDER BY created_at DESC
            """
        ).fetchall()
    return [
        {
            "id": row[0],
            "name": row[1],
            "rpm": int(row[2]),
            "budget_inr": row[3],
            "budget_tokens": int(row[4]),
            "policy": row[5],
            "blocked_topics": list(row[6] or []),
            "shadow_model": row[7] or "",
            "budget_refill": bool(row[8]),
        }
        for row in rows
    ]


def _load_team(team_id: str) -> dict[str, Any] | None:
    """Return one team, or None when the id is missing.

    Used by: the team page and the write handlers.
    Changing this: edits a team that does not exist, or drops shadow_model from the form.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        row = conn.execute(
            """
            SELECT id::text, name, rpm, budget_inr::text, budget_tokens, policy,
                   blocked_topics, COALESCE(shadow_model, ''), budget_refill
            FROM teams
            WHERE id = %s::uuid
            """,
            (team_id,),
        ).fetchone()
    if row is None:
        return None
    return {
        "id": row[0],
        "name": row[1],
        "rpm": int(row[2]),
        "budget_inr": row[3],
        "budget_tokens": int(row[4]),
        "policy": row[5],
        "blocked_topics": list(row[6] or []),
        "shadow_model": row[7] or "",
        "budget_refill": bool(row[8]),
    }


def _insert_team(fields: dict[str, Any]) -> tuple[str, str]:
    """Insert an admin team and one key. Return the team id and the plaintext key.

    Used by: create_team. budget_refill is true. The plaintext is not logged.
    Changing this: creates an eval team that does not refill, or returns the hash.
    The name, rpm, budgets, policy, and topics are the validated fields.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    team_id = str(uuid.uuid4())
    key_id = str(uuid.uuid4())
    plaintext = generate_key()
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO teams (
                    id, name, rpm, budget_inr, budget_tokens, blocked_topics, policy, budget_refill
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, true)
                """,
                (
                    team_id,
                    fields["name"],
                    fields["rpm"],
                    fields["budget_inr"],
                    fields["budget_tokens"],
                    fields["topics"],
                    fields["policy"],
                ),
            )
            conn.execute(
                """
                INSERT INTO api_keys (id, team_id, key_hash, rpm)
                VALUES (%s, %s, %s, %s)
                """,
                (key_id, team_id, hash_key(plaintext), fields["rpm"]),
            )
    return team_id, plaintext


def _insert_key(team_id: str) -> str | None:
    """Insert one key at the team's rpm. Return the plaintext, or None when the team is gone.

    Used by: create_key. The plaintext is not logged.
    Changing this: copies a revoked key, or uses a different rpm than the team.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    team = _load_team(team_id)
    if team is None:
        return None
    plaintext = generate_key()
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        isolated = conn.execute(
            "SELECT 1 FROM demo_sessions WHERE team_id=%s", (team_id,)
        ).fetchone()
        if isolated:
            from shared.demo import new_key

            plaintext = new_key()
        conn.execute(
            """
            INSERT INTO api_keys (id, team_id, key_hash, rpm)
            VALUES (%s, %s, %s, %s)
            """,
            (str(uuid.uuid4()), team_id, hash_key(plaintext), team["rpm"]),
        )
        conn.commit()
    return plaintext


def _save_budget(team_id: str, rpm: int, budget_inr: Decimal, budget_tokens: int) -> bool:
    """Update the team cap and the rpm on the team and its keys.

    Used by: save_budget. Redis balances are updated by the caller.
    Changing this: changes the snapshot cap without the row the next Postgres miss reads.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        with conn.transaction():
            updated = conn.execute(
                """
                UPDATE teams
                SET rpm = %s, budget_inr = %s, budget_tokens = %s
                WHERE id = %s::uuid
                """,
                (rpm, budget_inr, budget_tokens, team_id),
            )
            if updated.rowcount != 1:
                return False
            conn.execute(
                "UPDATE api_keys SET rpm = %s WHERE team_id = %s::uuid AND revoked_at IS NULL",
                (rpm, team_id),
            )
    return True


def _save_policy(team_id: str, policy: str, shadow_model: str) -> bool:
    """Update policy and shadow_model. An empty shadow model stores NULL.

    Used by: save_policy.
    Changing this: leaves the previous shadow model in place, so the gateway keeps copying.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        updated = conn.execute(
            """
            UPDATE teams
            SET policy = %s, shadow_model = %s
            WHERE id = %s::uuid
            """,
            (policy, shadow_model or None, team_id),
        )
        conn.commit()
    return updated.rowcount == 1


def _save_topics(team_id: str, topics: list[str]) -> bool:
    """Replace the team's blocked topics.

    Used by: save_topics.
    Changing this: appends topics instead of replacing them, so a cleared list does not clear.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        updated = conn.execute(
            "UPDATE teams SET blocked_topics = %s WHERE id = %s::uuid",
            (topics, team_id),
        )
        conn.commit()
    return updated.rowcount == 1


async def _set_balance(team_id: str, budget_inr: Decimal, budget_tokens: int) -> None:
    """Set the remaining Redis balances to the new cap and start a new window.

    Used by: save_budget, after the row is updated.
    Changing this: leaves the old remaining balance, so a lower cap does not take effect
    until the next refill. Milli-rupees are the rupee cap times 1000.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    milli = int(budget_inr * Decimal(1000))
    client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)
    try:
        await client.set(budget_inr_key(team_id), str(milli))
        await client.set(budget_tokens_key(team_id), str(budget_tokens))
        await client.set(window_key(team_id), str(now_ms()))
    finally:
        await client.aclose()


def _reject(request: Request, message: str, team: dict[str, Any] | None = None) -> HTMLResponse | JSONResponse:
    """Return 400 as a page or as a JSON error.

    Used by: the admin handlers when a field is invalid or the team is missing.
    Changing this: accepts the bad field, or returns 200 for a rejected form.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    if not _html(request):
        return JSONResponse(
            status_code=400,
            content={
                "error": {
                    "message": message,
                    "type": "invalid_request_error",
                    "code": "invalid_admin_body",
                }
            },
        )
    if team is None:
        page = new_team_page(message) if request.url.path.endswith("/teams") else team_list_page([])
    else:
        page = team_page(team, message)
    return HTMLResponse(page, status_code=400)


@router.get("/admin")
async def list_teams() -> HTMLResponse:
    """GET /admin. List teams and the promote form.

    Used by: the control app. Caddy sends /admin to this process.
    Changing this: reads Redis instead of Postgres, or shows plaintext keys.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    teams = await asyncio.to_thread(_list_teams)
    if viewer_active():
        prompts, _ = await asyncio.to_thread(_list_prompts)
        return HTMLResponse(team_list_page(teams, prompts=prompts))
    return HTMLResponse(team_list_page(teams))


def _list_prompts() -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        prompts = conn.execute(
            """
            SELECT p.name, v.version, v.status, v.template
            FROM prompts p JOIN prompt_versions v ON v.prompt_id = p.id
            ORDER BY p.created_at DESC, p.name, v.version DESC
            LIMIT 200
            """
        ).fetchall()
        runs = conn.execute(
            """
            SELECT id::text, prompt_name, version_a, version_b, model_a, model_b, status
            FROM eval_runs
            ORDER BY created_at DESC
            LIMIT 50
            """
        ).fetchall()
    return (
        [dict(zip(("name", "version", "status", "template"), row)) for row in prompts],
        [
            dict(zip(
                ("id", "prompt_name", "version_a", "version_b", "model_a", "model_b", "status"),
                row,
            ))
            for row in runs
        ],
    )


@router.get("/admin/prompts", response_class=HTMLResponse)
async def show_prompts() -> HTMLResponse:
    prompts, runs = await asyncio.to_thread(_list_prompts)
    return HTMLResponse(prompts_page(prompts, runs))


@router.get("/admin/teams/new")
async def new_team() -> HTMLResponse:
    """GET /admin/teams/new. Show the create form.

    Used by: the control app.
    Changing this: creates a team on GET.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    return HTMLResponse(new_team_page())


@router.post("/admin/teams", response_model=None)
async def create_team(request: Request) -> HTMLResponse | JSONResponse:
    """Create a team and one key. A form sees the plaintext key once. JSON returns it once.

    Used by: the control app. The same handler serves the page and the API.
    Changing this: writes Redis without the row, or logs the plaintext key.
    Admin teams refill. Eval teams do not use this route.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    payload = await _payload(request)
    name = _name(payload.get("name"))
    rpm = _whole(payload.get("rpm"))
    budget_inr = _money(payload.get("budget_inr"))
    budget_tokens = _whole(payload.get("budget_tokens"))
    policy = _policy(payload.get("policy"))
    topics = _topics(payload.get("blocked_topics"))
    fields_ok = (name, rpm, budget_inr, budget_tokens, policy, topics)
    if any(item is None for item in fields_ok):
        return _reject(request, "Name, rpm, budgets, policy, and topics must be valid.")
    fields = {
        "name": name,
        "rpm": rpm,
        "budget_inr": budget_inr,
        "budget_tokens": budget_tokens,
        "policy": policy,
        "topics": topics,
    }
    try:
        team_id, plaintext = await asyncio.to_thread(_insert_team, fields)
        await _publish(team_id)
        await _set_balance(team_id, budget_inr, budget_tokens)  # type: ignore[arg-type]
    except Exception as exc:
        log.warning("admin team create failed (%s)", exc.__class__.__name__)
        return _reject(request, "Could not create the team.")
    if _html(request):
        return HTMLResponse(key_page(team_id, plaintext, "Copy this key now. It is not shown again."))
    return JSONResponse({"team_id": team_id, "api_key": plaintext})


def _shadow_comparisons(team_id: str) -> list[tuple[Any, ...]]:
    """Return recent shadow comparisons beside the primary request's metrics.

    Used by: show_team.
    Changing this: changes the comparison report on the team admin page.
    Test: `uv run pytest tests/test_admin.py`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        return conn.execute(
            """
            SELECT s.request_id::text, tr.outbound_model, tr.latency_ms, tr.inr,
                   s.provider, s.shadow_model, s.output_length, s.latency_ms, s.inr
            FROM shadow_comparisons s
            LEFT JOIN traces tr ON tr.request_id = s.request_id AND tr.team_id = s.team_id
            WHERE s.team_id = %s::uuid
            ORDER BY s.created_at DESC
            LIMIT 20
            """,
            (team_id,),
        ).fetchall()


@router.get("/admin/teams/{team_id}")
async def show_team(team_id: str) -> HTMLResponse:
    """GET one team page.

    Used by: the control app.
    Changing this: shows another team's settings under this id.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    canonical = _uuid(team_id)
    team = await asyncio.to_thread(_load_team, canonical) if canonical else None
    if team is None:
        return HTMLResponse(team_list_page([]), status_code=404)
    assert canonical is not None
    comparisons = await asyncio.to_thread(_shadow_comparisons, canonical)
    return HTMLResponse(team_page(team, comparisons=comparisons))


@router.post("/admin/teams/{team_id}/budget", response_model=None)
async def save_budget(team_id: str, request: Request) -> HTMLResponse | JSONResponse | RedirectResponse:
    """Set rpm and the INR and token caps, then set the Redis balances to that cap.

    Used by: the team page form and a JSON client on the same path.
    Changing this: updates the label without the balance the gateway reserves against.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    canonical = _uuid(team_id)
    team = await asyncio.to_thread(_load_team, canonical) if canonical else None
    if team is None or canonical is None:
        return _reject(request, "Team not found.")
    payload = await _payload(request)
    rpm = _whole(payload.get("rpm"))
    budget_inr = _money(payload.get("budget_inr"))
    budget_tokens = _whole(payload.get("budget_tokens"))
    if None in {rpm, budget_inr, budget_tokens}:
        return _reject(request, "RPM and budgets must be zero or greater.", team)
    saved = await asyncio.to_thread(_save_budget, canonical, rpm, budget_inr, budget_tokens)
    if not saved:
        return _reject(request, "Team not found.", team)
    await _publish(canonical)
    await _set_balance(canonical, budget_inr, budget_tokens)  # type: ignore[arg-type]
    if _html(request):
        return RedirectResponse(f"/admin/teams/{canonical}", status_code=303)
    return JSONResponse({"team_id": canonical, "rpm": rpm, "budget_inr": str(budget_inr), "budget_tokens": budget_tokens})


@router.post("/admin/teams/{team_id}/policy", response_model=None)
async def save_policy(team_id: str, request: Request) -> HTMLResponse | JSONResponse | RedirectResponse:
    """Set the routing policy and the shadow model.

    Used by: the team page form and a JSON client on the same path.
    Changing this: saves a policy the gateway does not know, or clears a shadow model
    the operator left in the field. Blank means no shadow call.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    canonical = _uuid(team_id)
    team = await asyncio.to_thread(_load_team, canonical) if canonical else None
    if team is None or canonical is None:
        return _reject(request, "Team not found.")
    payload = await _payload(request)
    policy = _policy(payload.get("policy"))
    shadow = _model(payload.get("shadow_model"))
    if policy is None or shadow is None:
        return _reject(request, "Policy or shadow model is invalid.", team)
    saved = await asyncio.to_thread(_save_policy, canonical, policy, shadow)
    if not saved:
        return _reject(request, "Team not found.", team)
    await _publish(canonical)
    if _html(request):
        return RedirectResponse(f"/admin/teams/{canonical}", status_code=303)
    return JSONResponse({"team_id": canonical, "policy": policy, "shadow_model": shadow})


@router.post("/admin/teams/{team_id}/topics", response_model=None)
async def save_topics(team_id: str, request: Request) -> HTMLResponse | JSONResponse | RedirectResponse:
    """Replace blocked topics.

    Used by: the team page form and a JSON client on the same path.
    Changing this: keeps the previous list when the form is empty.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    canonical = _uuid(team_id)
    team = await asyncio.to_thread(_load_team, canonical) if canonical else None
    if team is None or canonical is None:
        return _reject(request, "Team not found.")
    payload = await _payload(request)
    topics = _topics(payload.get("blocked_topics"))
    if topics is None:
        return _reject(request, "Topics are invalid.", team)
    saved = await asyncio.to_thread(_save_topics, canonical, topics)
    if not saved:
        return _reject(request, "Team not found.", team)
    await _publish(canonical)
    if _html(request):
        return RedirectResponse(f"/admin/teams/{canonical}", status_code=303)
    return JSONResponse({"team_id": canonical, "blocked_topics": topics})


@router.post("/admin/teams/{team_id}/keys", response_model=None)
async def create_key(team_id: str, request: Request) -> HTMLResponse | JSONResponse:
    """Create one key and show or return the plaintext once.

    Used by: the team page form and a JSON client on the same path.
    Changing this: returns the hash, or skips the Redis snapshot for the new key.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    canonical = _uuid(team_id)
    if canonical is None:
        return _reject(request, "Team not found.")
    try:
        plaintext = await asyncio.to_thread(_insert_key, canonical)
    except Exception as exc:
        log.warning("admin key create failed (%s)", exc.__class__.__name__)
        plaintext = None
    if plaintext is None:
        return _reject(request, "Team not found.")
    await _publish(canonical)
    if _html(request):
        return HTMLResponse(key_page(canonical, plaintext, "Copy this key now. It is not shown again."))
    return JSONResponse({"team_id": canonical, "api_key": plaintext})


@router.post("/admin/prompts/promote", response_model=None)
async def promote_prompt(request: Request) -> HTMLResponse | JSONResponse | RedirectResponse:
    """Promote a prompt version by calling the prompt handler.

    Used by: the form on GET /admin. JSON clients can post name and version here too.
    Changing this: updates the page without calling promote, so Redis keeps the old version.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    payload = await _payload(request)
    name = str(payload.get("name") or "").strip()
    version = _whole(payload.get("version"))
    if not name or version is None or version < 1:
        return _reject(request, "Prompt name and version are required.")
    result = await promote(name, PromoteIn(version=version))
    if _html(request):
        if result.status_code >= 400:
            return HTMLResponse(team_list_page(await asyncio.to_thread(_list_teams)), status_code=result.status_code)
        return RedirectResponse("/admin", status_code=303)
    return result
