"""Resolve a team bearer key. Redis is the warm path. Postgres fills a miss."""

from __future__ import annotations

import asyncio
import json
import os
from dataclasses import dataclass
from decimal import Decimal

import psycopg
from redis.asyncio import Redis

from shared.keys import hash_key, parse_bearer
from shared.redis_client import command_client

_miss_locks: dict[tuple[int, str], asyncio.Lock] = {}


@dataclass(frozen=True)
class TeamKey:
    """Frozen view of one accepted team key: team, key id, rpm, policy, blocked topics, and
    the two budgets.

    Used by: authenticate's return value, then gateway.chat for logging, policy order, the
    usage record, the RPM and budget reserve, prompt rendering, and the semantic cache.
    budget_refill is false for eval teams. pinned_prompt is used when model is auto and the
    request names no prompt. cache_enabled defaults on. A missing snapshot field keeps the
    cache on, with a 10 minute TTL and a cosine threshold of 0.97.
    shadow_model is empty unless an admin set one. The gateway copies the request to that
    model only after the client response is closed.
    Changing this: adds or renames a field that authenticate must fill. Chat reads team_id and policy
    on every completion. A missing policy falls back to best_quality only in
    team_key_from_snapshot. A missing pinned_prompt means no automatic prompt.
    Test: `uv run pytest tests/test_gateway_contract.py tests/test_routing.py tests/test_prompts.py tests/test_cache.py`.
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
    cache_enabled: bool = True
    cache_ttl_seconds: int = 600
    cache_threshold: str = "0.97"
    shadow_model: str = ""


def snapshot_redis_key(key_hash: str) -> str:
    """Return the Redis key apikey:<sha256> for one team-key snapshot. The key has no TTL.

    Used by: write_snapshot and read_snapshot in this module.
    Changing this: moves the warm auth cache. Existing snapshots are missed, so every request falls
    through to Postgres until a new snapshot is written.
    Test: `uv run pytest tests/test_routing.py::test_chaos_falls_back_and_the_next_call_still_prefers_the_policy`.
    """
    return f"apikey:{key_hash}"


def _client() -> Redis:
    """Return the shared Redis client for this event loop.

    Used by: write_snapshot and read_snapshot. RPM and budget commands use the same pool.
    Changing this: opens a connection per snapshot read. decode_responses stays on so the
    snapshot is text. Callers must not close the client after one command.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
    return command_client()


async def write_snapshot(key_hash: str, snapshot: dict[str, object]) -> None:
    """Store a team-key JSON snapshot at apikey:<hash> with no expiry.

    Used by: authenticate after a Postgres miss, control.hooks.create_eval_team, and
    tests/test_routing.py::_key when a test sets a non-default policy.
    Changing this: makes the next authenticate miss Redis. Auth still works from Postgres, but a test
    that only updates SQL and not this snapshot does not change policy, because auth
    reads Redis first.
    Test: `uv run pytest tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default`.
    """
    await _client().set(snapshot_redis_key(key_hash), json.dumps(snapshot))


def snapshot_from_raw(raw: object) -> dict[str, object] | None:
    """Parse one Redis snapshot value. Return None when it is empty or not a JSON object.

    Used by: read_snapshot, and gateway.chat._route_bundle after the bundled GET.
    Changing this: accepts a list or a string as a team, or drops a valid object. A non-object
    still misses through to Postgres. Invalid JSON still raises, matching a direct GET.
    Test: `uv run pytest tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected`.
    """
    if not isinstance(raw, (str, bytes)) or raw == "" or raw == b"":
        return None
    loaded = json.loads(raw)
    if not isinstance(loaded, dict):
        return None
    return loaded


async def read_snapshot(key_hash: str) -> dict[str, object] | None:
    """Load a team-key snapshot from Redis. Return None on a miss or when the value is not
    a JSON object.

    Used by: authenticate, and tests/test_routing.py::_key before it overwrites policy.
    Changing this: makes auth ignore the warm cache or accept a non-object payload. A revoked key stays
    valid until this snapshot is deleted; revocation is not implemented.
    Test: `uv run pytest tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected`.
    """
    return snapshot_from_raw(await _client().get(snapshot_redis_key(key_hash)))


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
                   COALESCE(t.pinned_prompt, ''),
                   t.cache_enabled, t.cache_ttl_seconds, t.cache_threshold::text,
                   t.budget_refill, COALESCE(t.shadow_model, '')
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
        "budget_refill": bool(row[11]),
        "pinned_prompt": row[7] or "",
        "cache_enabled": row[8],
        "cache_ttl_seconds": row[9],
        "cache_threshold": row[10],
        "shadow_model": row[12] or "",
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


def _cache_enabled(snapshot: dict[str, object]) -> bool:
    """Return whether this team may use the semantic cache. A missing field stays on.

    Used by: team_key_from_snapshot. Eval-hook snapshots may omit the field.
    Changing this: turns cache off for every existing Redis snapshot, or ignores an explicit
    false. The strings 0, false, no, and off count as disabled. Any other present value is on.
    Test: `uv run pytest tests/test_cache.py::test_a_team_with_cache_off_always_misses`.
    """
    if "cache_enabled" not in snapshot or snapshot.get("cache_enabled") is None:
        return True
    value = snapshot.get("cache_enabled")
    if isinstance(value, bool):
        return value
    if isinstance(value, int):
        return value != 0
    if isinstance(value, str):
        return value.strip().lower() not in {"0", "false", "no", "off"}
    return True


def _cache_ttl(value: object) -> int:
    """Return the cache TTL in seconds. A missing or bad value is 600.

    Used by: team_key_from_snapshot. The worker stores expires_at from this many seconds.
    Changing this: expires a row immediately, or keeps a row past the team's TTL.
    A negative number falls back to 600.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    if value is None:
        return 600
    try:
        seconds = int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 600
    if seconds < 0:
        return 600
    return seconds


def _cache_threshold(value: object) -> str:
    """Return the cosine threshold as a decimal string. A missing or bad value is 0.97.

    Used by: team_key_from_snapshot. The lookup compares similarity with this number.
    Changing this: serves a weak neighbor, or refuses a row the team would have accepted.
    Only values from 0 through 1 are kept.
    Test: `uv run pytest tests/test_cache.py::test_a_second_neighbor_with_a_different_answer_is_a_miss`.
    """
    if value is None:
        return "0.97"
    try:
        number = Decimal(str(value))
    except Exception:
        return "0.97"
    if number < 0 or number > 1:
        return "0.97"
    return format(number, "f")


def _optional_text(value: object) -> str:
    """Return a snapshot string, or an empty string when the value is not text.

    Used by: team_key_from_snapshot for shadow_model. A missing field means no shadow call.
    Changing this: sends a shadow request when the team did not set a model, or drops a model
    the admin page stored. Only a string is accepted.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    if isinstance(value, str):
        return value
    return ""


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
        cache_enabled=_cache_enabled(snapshot),
        cache_ttl_seconds=_cache_ttl(snapshot.get("cache_ttl_seconds")),
        cache_threshold=_cache_threshold(snapshot.get("cache_threshold")),
        shadow_model=_optional_text(snapshot.get("shadow_model")),
    )


async def authenticate(
    header: str | None,
    snapshot: dict[str, object] | None = None,
    *,
    from_cache: bool = False,
) -> tuple[TeamKey | None, str | None]:
    """Resolve an Authorization header to a TeamKey. Return (None, missing_api_key) or
    (None, invalid_api_key) when it does not.

    Used by: gateway.chat.chat_completions on every POST /v1/chat/completions. Redis is tried
    first. A Postgres hit is copied back to Redis, and a failed copy is ignored.
    Changing this: changes who receives 401 and which policy the router uses. Do not log the plaintext
    key. A Redis hit ignores a later SQL change until the snapshot is rewritten or
    deleted. from_cache=True uses the snapshot argument and skips the GET. That argument
    may be None, which is a confirmed miss. The default still reads Redis.
    Test: `uv run pytest tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
    token = parse_bearer(header)
    if token is None:
        return None, "missing_api_key"
    key_hash = hash_key(token)
    if not from_cache:
        snapshot = await read_snapshot(key_hash)
    if snapshot is None:
        lock_key = (id(asyncio.get_running_loop()), key_hash)
        lock = _miss_locks.get(lock_key)
        if lock is None:
            lock = asyncio.Lock()
            _miss_locks[lock_key] = lock
        async with lock:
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
