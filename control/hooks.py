"""Judge hooks. They answer only when TOMATO_EVAL_HOOKS=1."""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from decimal import Decimal

import psycopg
from fastapi import APIRouter
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from shared.auth import write_snapshot
from shared.keys import generate_key, hash_key
from shared.providers import provider_names

log = logging.getLogger("control.hooks")

router = APIRouter()

DEFAULT_RPM = 60
DEFAULT_BUDGET_INR = Decimal("1000")
DEFAULT_BUDGET_TOKENS = 1_000_000


class EvalTeamIn(BaseModel):
    rpm: int | None = Field(default=None, ge=0)
    budget_inr: Decimal | None = Field(default=None, ge=0)
    blocked_topics: list[str] | None = None


def hooks_enabled() -> bool:
    return os.environ.get("TOMATO_EVAL_HOOKS", "0").strip().lower() in {"1", "true", "yes", "on"}


def _disabled() -> JSONResponse:
    return JSONResponse(status_code=404, content={"detail": "Not Found"})


def _insert_team(body: EvalTeamIn) -> tuple[str, dict[str, object]]:
    team_id = uuid.uuid4()
    key_id = uuid.uuid4()
    plaintext = generate_key()
    key_hash = hash_key(plaintext)
    rpm = DEFAULT_RPM if body.rpm is None else body.rpm
    budget_inr = DEFAULT_BUDGET_INR if body.budget_inr is None else body.budget_inr
    topics = body.blocked_topics or []
    name = f"eval-{team_id.hex[:8]}"
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO teams (id, name, rpm, budget_inr, budget_tokens, blocked_topics, policy)
                VALUES (%s, %s, %s, %s, %s, %s, 'best_quality')
                """,
                (team_id, name, rpm, budget_inr, DEFAULT_BUDGET_TOKENS, topics),
            )
            conn.execute(
                """
                INSERT INTO api_keys (id, team_id, key_hash, rpm)
                VALUES (%s, %s, %s, %s)
                """,
                (key_id, team_id, key_hash, rpm),
            )
    snapshot = {
        "team_id": str(team_id),
        "key_id": str(key_id),
        "rpm": rpm,
        "policy": "best_quality",
        "blocked_topics": topics,
        "budget_inr": str(budget_inr),
        "budget_tokens": DEFAULT_BUDGET_TOKENS,
    }
    log.info("eval team created team=%s", team_id)
    return plaintext, snapshot


@router.post("/api/eval/team")
async def create_eval_team(body: EvalTeamIn | None = None) -> JSONResponse:
    if not hooks_enabled():
        return _disabled()
    incoming = body or EvalTeamIn()
    try:
        plaintext, snapshot = await asyncio.to_thread(_insert_team, incoming)
    except Exception as exc:
        log.warning("eval team create failed (%s)", exc.__class__.__name__)
        return JSONResponse(
            status_code=503,
            content={
                "error": {
                    "message": "Could not create team",
                    "type": "server_error",
                    "code": "team_create_failed",
                }
            },
        )
    try:
        await write_snapshot(hash_key(plaintext), snapshot)
    except Exception as exc:
        log.warning("eval team snapshot failed (%s)", exc.__class__.__name__)
    return JSONResponse({"api_key": plaintext})


@router.get("/api/eval/providers")
async def list_providers() -> JSONResponse:
    if not hooks_enabled():
        return _disabled()
    return JSONResponse({"providers": provider_names()})
