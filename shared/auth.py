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
    """Frozen view of one accepted team key: team, key id, rpm, policy, blocked topics, and
    the two budgets.

    Used by: authenticate's return value, then gateway.chat for logging, policy order, the
    usage record, the RPM and budget reserve, and prompt rendering. budget_refill is false
    for eval teams. pinned_prompt is used when model is auto and the request names no prompt.
    Changing this: adds or renames a field that authenticate must fill. Chat reads team_id and policy
    on every completion. A missing policy falls back to best_quality only in
    team_key_from_snapshot. A missing pinned_prompt means no automatic prompt.
    Test: `uv run pytest tests/test_gateway_contract.py tests/test_routing.py tests/test_prompts.py`.
    """
    team_id: str
    key_id: str
    rpm: int
    policy: str
    blocked_topics: tuple[str, ...]
    budget_inr: str
    budget_tokens: int
    budget_refill: bool = False
    pinned_prompt: str = ""


def snapshot_redis_key(key_hash: str) -> str:
    """Return the Redis key apikey:<sha256> for one team-key snapshot. The key has no TTL.

    Used by: write_snapshot and read_snapshot in this module.
    Changing this: moves the warm auth cache. Existing snapshots are missed, so every request falls
    through to Postgres until a new snapshot is written.
    Test: `uv run pytest tests/test_routing.py::test_chaos_falls_back_and_the_next_call_still_prefers_the_policy`.
    """
    return f"apikey:{key_hash}"


def _client() -> Redis:
    """Open a Redis client from REDIS_URL with decoded responses and a 2 second connect
    timeout.

    Used by: write_snapshot and read_snapshot. The breaker and usage modules open their own
    clients.
    Changing this: changes auth's Redis connection. decode_responses=False would store bytes and break
    the JSON snapshot. A missing REDIS_URL raises at call time.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
    return Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)


async def write_snapshot(key_hash: str, snapshot: dict[str, object]) -> None:
    """Store a team-key JSON snapshot at apikey:<hash> with no expiry.

    Used by: authenticate after a Postgres miss, control.hooks.create_eval_team, and
    tests/test_routing.py::_key when a test sets a non-default policy.
    Changing this: makes the next authenticate miss Redis. Auth still works from Postgres, but a test
    that only updates SQL and not this snapshot does not change policy, because auth
    reads Redis first.
    Test: `uv run pytest tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default`.
    """
    client = _client()
    try:
        await client.set(snapshot_redis_key(key_hash), json.dumps(snapshot))
    finally:
        await client.aclose()


async def read_snapshot(key_hash: str) -> dict[str, object] | None:
    """Load a team-key snapshot from Redis. Return None on a miss or when the value is not
    a JSON object.

    Used by: authenticate, and tests/test_routing.py::_key before it overwrites policy.
    Changing this: makes auth ignore the warm cache or accept a non-object payload. A revoked key stays
    valid until this snapshot is deleted; revocation is not implemented.
    Test: `uv run pytest tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected`.
    """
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
    """Load an unrevoked key by its hash, joined to its team. Return None when no row
    matches.

    Used by: authenticate, on a Redis miss, via asyncio.to_thread.
    Changing this: changes who can call the gateway. Dropping the revoked_at filter would accept a
    revoked row once revocation exists. The selected columns must match
    team_key_from_snapshot.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        row = conn.execute(
            """
            SELECT k.id::text, k.team_id::text, k.rpm, t.policy,
                   t.blocked_topics, t.budget_inr::text, t.budget_tokens,
                   COALESCE(t.pinned_prompt, '')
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
        "pinned_prompt": row[7] or "",
    }


def _refill_flag(value: object) -> bool:
    """Return whether this team refills its cap after 24 hours.

    Used by: team_key_from_snapshot. Eval teams store false. An admin team stores true.
    Changing this: refills a judge team whose budget_inr is meant to be exhausted, or stops an admin
    refill. The strings 1, true, yes, and on count as true.
    Test: `uv run pytest tests/test_budgets.py::test_eval_budget_does_not_refill tests/test_budgets.py::test_admin_budget_refills_after_a_day`.
    """
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() in {"1", "true", "yes", "on"}
    return False


def _pinned_prompt(value: object) -> str:
    """Return the pinned prompt name, or an empty string when the snapshot has none.

    Used by: team_key_from_snapshot. Eval-hook snapshots store an empty string.
    Changing this: applies a prompt on auto when the team did not pin one, or drops a pin
    the control plane stored. Only a string is accepted.
    Test: `uv run pytest tests/test_prompts.py::test_auto_uses_the_pinned_prompt`.
    """
    if isinstance(value, str):
        return value
    return ""


def team_key_from_snapshot(snapshot: dict[str, object]) -> TeamKey:
    """Build a TeamKey from a snapshot dict. A missing policy becomes best_quality. Topics
    that are not a list become empty.

    Used by: authenticate, after Redis or Postgres returns a snapshot.
    Changing this: changes the policy, budgets, and topics chat sees. A bad cast raises and fails the
    request instead of returning invalid_api_key.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies tests/test_gateway_contract.py::test_auto_uses_xai_default_and_a_known_model_stays_pinned`.
    """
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
        budget_refill=_refill_flag(snapshot.get("budget_refill")),
        pinned_prompt=_pinned_prompt(snapshot.get("pinned_prompt")),
    )


async def authenticate(header: str | None) -> tuple[TeamKey | None, str | None]:
    """Resolve an Authorization header to a TeamKey. Return (None, missing_api_key) or
    (None, invalid_api_key) when it does not.

    Used by: gateway.chat.chat_completions on every POST /v1/chat/completions. Redis is tried
    first. A Postgres hit is copied back to Redis, and a failed copy is ignored.
    Changing this: changes who receives 401 and which policy the router uses. Do not log the plaintext
    key. A Redis hit ignores a later SQL change until the snapshot is rewritten or
    deleted.
    Test: `uv run pytest tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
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
