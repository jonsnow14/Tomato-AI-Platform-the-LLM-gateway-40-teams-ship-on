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
    """Return the Redis key usage:<request id> for one stored provider usage object.

    Used by: store_usage and read_usage in this module.
    Changing this: makes new usage land on a different key from the one readers use. The contract tests
    look up the id from the provider response.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider tests/test_routing.py::test_stream_fallback_keeps_the_provider_usage`.
    """
    return f"usage:{request_id}"


async def store_usage(
    request_id: str,
    team_id: str,
    provider: str,
    requested_model: str,
    outbound_model: str,
    usage: dict[str, object],
) -> None:
    """Save the provider usage object and the routing facts under usage:<request id> for
    one day. The usage object is copied as the provider sent it.

    Used by: gateway.chat._remember after a non-stream completion and after a stream finishes.
    Changing this: changes the record the phase 1 exit check compares to the provider usage chunk.
    Inventing token counts here would hide a provider that omitted usage. A missing
    request id is ignored by the caller.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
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
    """Load one stored usage record. Return None when the key is missing or the value is
    not a JSON object.

    Used by: tests/test_gateway_contract.py::_sync_read and
    tests/test_routing.py::test_stream_fallback_keeps_the_provider_usage. The running
    gateway does not read it back.
    Changing this: makes those tests unable to prove the stored usage matches the provider chunk. The
    TTL is 86400 seconds, set by store_usage.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider tests/test_routing.py::test_stream_fallback_keeps_the_provider_usage`.
    """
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
