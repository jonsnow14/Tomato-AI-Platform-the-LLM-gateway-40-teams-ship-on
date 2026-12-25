"""Remember provider usage from a completion.

Phase 5's trace worker replaces this. The key lives for a day so a check can
read the same prompt and completion counts the provider sent.
"""

from __future__ import annotations

import json
import os

from redis.asyncio import Redis

USAGE_TTL_SECONDS = 24 * 60 * 60


def usage_redis_key(request_id: str) -> str:
    return f"usage:{request_id}"


async def store_usage(
    request_id: str,
    team_id: str,
    provider: str,
    requested_model: str,
    outbound_model: str,
    usage: dict[str, object],
) -> None:
    payload = {
        "request_id": request_id,
        "team_id": team_id,
        "provider": provider,
        "requested_model": requested_model,
        "outbound_model": outbound_model,
        "usage": usage,
    }
    client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)
    try:
        await client.set(usage_redis_key(request_id), json.dumps(payload), ex=USAGE_TTL_SECONDS)
    finally:
        await client.aclose()


async def read_usage(request_id: str) -> dict[str, object] | None:
    client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)
    try:
        raw = await client.get(usage_redis_key(request_id))
    finally:
        await client.aclose()
    if not raw:
        return None
    loaded = json.loads(raw)
    if not isinstance(loaded, dict):
        return None
    return loaded
