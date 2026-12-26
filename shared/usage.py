"""Remember provider usage from a completion.

The key lives for a day so a check can read the same prompt and completion
counts the provider sent. The trace worker stores those counts in Postgres.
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
    usage_source: str = "provider",
) -> None:
    """Save the usage object, its source, and the routing facts under usage:<request id>.

    Used by: gateway.chat._remember after a completion. usage_source is provider when the token
    counts came from the provider, and estimated when they did not.
    Changing this: changes the record compared with the provider usage chunk. Copy the provider object
    through unchanged. A missing request id is ignored by the caller.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider tests/test_budgets.py::test_stream_stores_provider_usage`.
    """
    payload: dict[str, object] = {
        "request_id": request_id,
        "team_id": team_id,
        "provider": provider,
        "requested_model": requested_model,
        "outbound_model": outbound_model,
        "usage": usage,
        "usage_source": usage_source,
    }
    prompt_tokens = usage.get("prompt_tokens")
    completion_tokens = usage.get("completion_tokens")
    if isinstance(prompt_tokens, int) and isinstance(completion_tokens, int):
        payload["prompt_tokens"] = prompt_tokens
        payload["completion_tokens"] = completion_tokens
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
