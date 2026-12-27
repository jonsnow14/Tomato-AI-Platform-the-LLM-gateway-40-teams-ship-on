"""Shared state and limits for the optional public mock demo."""

from __future__ import annotations

import os
import secrets
import time
from contextvars import ContextVar
from typing import Any

import psycopg
from starlette.responses import JSONResponse

from shared.keys import hash_key, parse_bearer
from shared.redis_client import command_client

PREFIX = "tomatodemo_"
public_demo: ContextVar[bool] = ContextVar("public_demo", default=False)
demo_agent: ContextVar[tuple[str, str, str] | None] = ContextVar("demo_agent", default=None)
demo_ineligible_refund: ContextVar[bool] = ContextVar("demo_ineligible_refund", default=False)

_LIMIT = """
for i = 1, #KEYS do
  local count = tonumber(redis.call('GET', KEYS[i]) or '0')
  if count >= tonumber(ARGV[(i - 1) * 2 + 1]) then
    return i
  end
end
for i = 1, #KEYS do
  local count = redis.call('INCR', KEYS[i])
  if count == 1 then
    redis.call('EXPIRE', KEYS[i], ARGV[(i - 1) * 2 + 2])
  end
end
return 0
"""


def enabled() -> bool:
    return os.environ.get("TOMATO_PUBLIC_DEMO", "0").strip().lower() in {"1", "true", "yes", "on"}


def new_key() -> str:
    return PREFIX + secrets.token_urlsafe(32)


def demo_token(header: str | None) -> str | None:
    token = parse_bearer(header)
    return token if token and token.startswith(PREFIX) else None


def error(status: int, message: str, code: str = "demo_error") -> JSONResponse:
    headers = {"Cache-Control": "no-store"}
    if status == 429:
        headers["Retry-After"] = "60"
    return JSONResponse(
        {"error": {"message": message, "type": "invalid_request_error", "code": code}},
        status_code=status,
        headers=headers,
    )


def window(name: str, period: int, limit: int) -> tuple[str, int, int]:
    now = int(time.time())
    return (f"demo:limit:{name}:{period}:{now // period}", limit, period - now % period)


async def limit(items: list[tuple[str, int, int]]) -> JSONResponse | None:
    try:
        args: list[int] = []
        for _, maximum, ttl in items:
            args.extend([maximum, ttl])
        result = await command_client().eval(_LIMIT, len(items), *[i[0] for i in items], *args)
    except Exception:
        return error(503, "Demo limits are unavailable", "demo_unavailable")
    if int(result):
        return error(429, "Public demo limit reached; try again later", "demo_rate_limited")
    return None


async def request_limit(team_id: str) -> JSONResponse | None:
    return await limit([
        window("requests", 60, 120),
        window("requests", 86400, 1500),
        window("minute:" + team_id, 60, 30),
        ("demo:session:" + team_id, 100, 172800),
    ])


def connect() -> psycopg.Connection[Any]:
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3)


def lookup(token: str) -> dict[str, Any] | None:
    with connect() as conn:
        row = conn.execute(
            """
            SELECT d.team_id::text, d.prompt_name, d.order_id, d.dataset_id::text, d.expires_at
            FROM demo_sessions d
            JOIN api_keys k ON k.team_id = d.team_id
            WHERE k.key_hash = %s AND k.revoked_at IS NULL AND d.expires_at > now()
            """,
            (hash_key(token),),
        ).fetchone()
    if row is None:
        return None
    return {
        "team_id": row[0],
        "prompt": row[1],
        "order_id": row[2],
        "dataset_id": row[3],
        "expires_at": row[4].isoformat(),
    }
