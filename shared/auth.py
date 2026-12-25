"""Resolve a team bearer key. Redis is the warm path. Postgres fills a miss."""

from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass

import psycopg
from redis.asyncio import Redis

from shared.keys import hash_key, parse_bearer


@dataclass(frozen=True)
class TeamKey:
    team_id: str
    key_id: str
    rpm: int
    policy: str
    blocked_topics: tuple[str, ...]
    budget_inr: str
    budget_tokens: int


def snapshot_redis_key(key_hash: str) -> str:
    return f"apikey:{key_hash}"


def _client() -> Redis:
    return Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)


async def write_snapshot(key_hash: str, snapshot: dict[str, object]) -> None:
    client = _client()
    try:
        await client.set(snapshot_redis_key(key_hash), json.dumps(snapshot))
    finally:
        await client.aclose()


async def read_snapshot(key_hash: str) -> dict[str, object] | None:
    client = _client()
    try:
        raw = await client.get(snapshot_redis_key(key_hash))
    finally:
        await client.aclose()
    if not raw:
        return None
    loaded = json.loads(raw)
    if not isinstance(loaded, dict):
        return None
    return loaded


def load_snapshot_postgres(key_hash: str) -> dict[str, object] | None:
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        row = conn.execute(
            """
            SELECT k.id::text, k.team_id::text, k.rpm, t.policy,
                   t.blocked_topics, t.budget_inr::text, t.budget_tokens
            FROM api_keys k
            JOIN teams t ON t.id = k.team_id
            WHERE k.key_hash = %s AND k.revoked_at IS NULL
            """,
            (key_hash,),
        ).fetchone()
    if row is None:
        return None
    topics = row[4] or []
    return {
        "team_id": row[1],
        "key_id": row[0],
        "rpm": int(row[2]),
        "policy": row[3],
        "blocked_topics": list(topics),
        "budget_inr": row[5],
        "budget_tokens": int(row[6]),
    }


def team_key_from_snapshot(snapshot: dict[str, object]) -> TeamKey:
    topics = snapshot.get("blocked_topics") or []
    if not isinstance(topics, list):
        topics = []
    return TeamKey(
        team_id=str(snapshot["team_id"]),
        key_id=str(snapshot["key_id"]),
        rpm=int(snapshot["rpm"]),
        policy=str(snapshot.get("policy") or "best_quality"),
        blocked_topics=tuple(str(topic) for topic in topics),
        budget_inr=str(snapshot.get("budget_inr") or "0"),
        budget_tokens=int(snapshot.get("budget_tokens") or 0),
    )


async def authenticate(header: str | None) -> tuple[TeamKey | None, str | None]:
    """Return (team, error_code). error_code is missing_api_key or invalid_api_key."""
    token = parse_bearer(header)
    if token is None:
        return None, "missing_api_key"
    key_hash = hash_key(token)
    snapshot = await read_snapshot(key_hash)
    if snapshot is None:
        snapshot = await asyncio.to_thread(load_snapshot_postgres, key_hash)
        if snapshot is None:
            return None, "invalid_api_key"
        try:
            await write_snapshot(key_hash, snapshot)
        except Exception:
            # The request can still proceed. The next call fills Redis again.
            pass
    return team_key_from_snapshot(snapshot), None
