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
    """Optional body for POST /api/eval/team: rpm and budget_inr at or above zero, and a
    list of blocked topics. Policy is not accepted.

    Used by: create_eval_team. Omitted fields use the defaults in _insert_team. A negative rpm or
    budget is a 422 from pydantic.
    Changing this: adds a field the eval harness does not send, or rejects a body the harness does
    send. There is no policy field; tests that need another policy update the row and
    the Redis snapshot.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
    rpm: int | None = Field(default=None, ge=0)
    budget_inr: Decimal | None = Field(default=None, ge=0)
    blocked_topics: list[str] | None = None


def hooks_enabled() -> bool:
    """Return true only when TOMATO_EVAL_HOOKS is 1, true, yes, or on, ignoring case and
    surrounding space.

    Used by: create_eval_team and list_providers. The default in the environment example is 0.
    Changing this: exposes team minting on the public origin when the flag is off, or hides it when the
    eval harness sets the flag. Both routes then 404 with FastAPI's detail body.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_are_hidden_when_the_flag_is_off tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
    return os.environ.get("TOMATO_EVAL_HOOKS", "0").strip().lower() in {"1", "true", "yes", "on"}


def _disabled() -> JSONResponse:
    """Return the 404 body {"detail": "Not Found"} used when eval hooks are off.

    Used by: create_eval_team and list_providers.
    Changing this: makes a disabled hook look like a gateway error envelope instead of FastAPI's
    not-found body. The contract test expects status 404.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_are_hidden_when_the_flag_is_off`.
    """
    return JSONResponse(status_code=404, content={"detail": "Not Found"})


def _insert_team(body: EvalTeamIn) -> tuple[str, dict[str, object]]:
    """Insert a team and one api key. Defaults are rpm 60, budget 1000 INR, 1000000 tokens,
    no blocked topics, and policy best_quality. Return the plaintext key and the Redis
    snapshot.

    Used by: create_eval_team, through asyncio.to_thread. The plaintext is not logged.
    Changing this: changes the row the new key authenticates as. The response must still be only the
    api_key. The name is eval- plus eight hex characters of the team id.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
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
        "budget_refill": False,
        "pinned_prompt": "",
        "cache_enabled": True,
        "cache_ttl_seconds": 600,
        "cache_threshold": "0.97",
    }
    log.info("eval team created team=%s", team_id)
    return plaintext, snapshot


@router.post("/api/eval/team")
async def create_eval_team(body: EvalTeamIn | None = None) -> JSONResponse:
    """POST /api/eval/team. When hooks are on, create a team and return only {"api_key":
    "tomato_..."}. A database error is 503 team_create_failed. A Redis snapshot error is
    logged and the key is still returned.

    Used by: the control app router. Caddy sends /api/eval/* to this process. Tests mint keys
    here.
    Changing this: changes how the eval harness gets a key. Logging the plaintext key or returning the
    hash breaks the contract. The body may be omitted.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers tests/test_gateway_contract.py::test_hooks_are_hidden_when_the_flag_is_off`.
    """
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
    """GET /api/eval/providers. When hooks are on, return the four provider names. When
    they are off, return 404.

    Used by: the control app router.
    Changing this: changes the provider list the eval harness reads. The names come from
    provider_names, which follows the catalog order.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
    if not hooks_enabled():
        return _disabled()
    return JSONResponse({"providers": provider_names()})
