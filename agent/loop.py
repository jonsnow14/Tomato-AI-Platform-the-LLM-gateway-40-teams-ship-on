"""Refund tool loop. Every model call goes to the gateway with the agent team key.

The process does not read XAI_API_KEY, GROQ_API_KEY, SARVAM_API_KEY, or
OPENAI_API_KEY. Those stay on the gateway. The token map for one operator
message is local to decide and is not stored.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import uuid
from decimal import Decimal

import httpx
import psycopg
from redis.asyncio import Redis

from agent.orders import run_tool
from agent.tokens import SpanBook, substitute, tokenize_message, tokenize_text
from shared.auth import write_snapshot
from shared.keys import generate_key, hash_key

log = logging.getLogger("refund-agent")

AGENT_NAME = "tomato-refund-agent"
AGENT_KEY = "refund:agent:api_key"
AGENT_BUDGET_INR = Decimal("100000")
AGENT_BUDGET_TOKENS = 100_000_000
AGENT_RPM = 10_000
MAX_ROUNDS = 4

SYSTEM = (
    "You are the Tomato refund agent. Call the tools to read the mock orders. "
    "Pass phone and email tokens through unchanged. "
    "Decide only from tool results and name the order id."
)

TOOLS: list[dict[str, object]] = [
    {
        "type": "function",
        "function": {
            "name": "get_order",
            "description": "Fetch one order by id. The result has order_id, status, amount_inr, and refundable.",
            "parameters": {
                "type": "object",
                "properties": {"order_id": {"type": "string"}},
                "required": ["order_id"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "search_orders",
            "description": "Find orders for the phone token from the user message.",
            "parameters": {
                "type": "object",
                "properties": {"phone": {"type": "string"}},
                "required": ["phone"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "issue_refund",
            "description": "Refund one order when the tool result says it is refundable.",
            "parameters": {
                "type": "object",
                "properties": {
                    "order_id": {"type": "string"},
                    "reason": {"type": "string"},
                },
                "required": ["order_id", "reason"],
                "additionalProperties": False,
            },
        },
    },
    {
        "type": "function",
        "function": {
            "name": "get_refund_policy",
            "description": "Return the refund rule. It does not look up a customer.",
            "parameters": {"type": "object", "properties": {}, "additionalProperties": False},
        },
    },
]


class RefundError(Exception):
    """A refund turn failed without quoting the operator message.

    Used by: decide and agent.app.refund. The text is a fixed status, not the user message.
    Changing this: lets a handler return the raw phone in an error body.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """


def gateway_headers(api_key: str) -> dict[str, str]:
    """Return the headers for one gateway call. The only credential is the team key.

    Used by: post_completion. Vendor keys are not read and are not copied from the environment.
    Changing this: sends a vendor key, or drops the bearer token so the gateway returns 401.
    Test: `uv run pytest tests/test_agent.py::test_gateway_headers_use_the_team_key_only`.
    """
    headers = {"Authorization": f"Bearer {api_key}"}
    from shared.providers import judge_mode

    from shared.demo import demo_agent

    if demo_agent.get() is not None:
        return headers
    if judge_mode.get() and os.environ.get("TOMATO_JUDGE_TOKEN", ""):
        headers["X-Tomato-Judge-Token"] = os.environ["TOMATO_JUDGE_TOKEN"]
    return headers


def _connect() -> psycopg.Connection:
    """Open a Postgres connection from DATABASE_URL.

    Used by: lookup_agent and mint_agent.
    Changing this: creates the agent team in the wrong database. connect_timeout stays short.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3)


def _redis() -> Redis:
    """Open a Redis client from REDIS_URL with decoded responses.

    Used by: ensure_agent_key. The client is closed by the caller.
    Changing this: leaves the plaintext team key on a client that is not closed, or turns
    the stored key into bytes. The plaintext is not logged.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    return Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)


def lookup_agent(plaintext: str) -> dict[str, object] | None:
    """Return the auth snapshot when this key belongs to the refund agent team.

    Used by: ensure_agent_key. A key for another team is ignored.
    Changing this: reuses a judge team key for refunds. The team name must be
    tomato-refund-agent. The plaintext is not logged.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    with _connect() as conn:
        row = conn.execute(
            """
            SELECT k.id::text, k.team_id::text, k.rpm, t.policy, t.blocked_topics,
                   t.budget_inr::text, t.budget_tokens, COALESCE(t.pinned_prompt, ''),
                   t.cache_enabled, t.cache_ttl_seconds, t.cache_threshold::text
            FROM api_keys k
            JOIN teams t ON t.id = k.team_id
            WHERE k.key_hash = %s AND k.revoked_at IS NULL AND t.name = %s
            """,
            (hash_key(plaintext), AGENT_NAME),
        ).fetchone()
    if row is None:
        return None
    topics = list(row[4] or [])
    return {
        "team_id": row[1],
        "key_id": row[0],
        "rpm": int(row[2]),
        "policy": row[3],
        "blocked_topics": topics,
        "budget_inr": row[5],
        "budget_tokens": int(row[6]),
        "budget_refill": False,
        "pinned_prompt": row[7] or "",
        "cache_enabled": row[8],
        "cache_ttl_seconds": row[9],
        "cache_threshold": row[10],
    }


def mint_agent() -> tuple[str, dict[str, object]]:
    """Create the agent team if needed and one new API key. Return the plaintext and snapshot.

    Used by: ensure_agent_key when Redis has no key for this database.
    Changing this: gives the agent a small budget or turns refill on. The budget does not
    refill. The plaintext is stored in Redis by the caller and is not logged here.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    plaintext = generate_key()
    key_hash = hash_key(plaintext)
    key_id = uuid.uuid4()
    with _connect() as conn:
        with conn.transaction():
            existing = conn.execute(
                "SELECT id FROM teams WHERE name = %s ORDER BY created_at LIMIT 1",
                (AGENT_NAME,),
            ).fetchone()
            if existing is None:
                team_id = uuid.uuid4()
                conn.execute(
                    """
                    INSERT INTO teams (
                        id, name, rpm, budget_inr, budget_tokens, blocked_topics, policy
                    )
                    VALUES (%s, %s, %s, %s, %s, '{}', 'best_quality')
                    """,
                    (team_id, AGENT_NAME, AGENT_RPM, AGENT_BUDGET_INR, AGENT_BUDGET_TOKENS),
                )
            else:
                team_id = existing[0]
            conn.execute(
                """
                INSERT INTO api_keys (id, team_id, key_hash, rpm)
                VALUES (%s, %s, %s, %s)
                """,
                (key_id, team_id, key_hash, AGENT_RPM),
            )
    snapshot = {
        "team_id": str(team_id),
        "key_id": str(key_id),
        "rpm": AGENT_RPM,
        "policy": "best_quality",
        "blocked_topics": [],
        "budget_inr": str(AGENT_BUDGET_INR),
        "budget_tokens": AGENT_BUDGET_TOKENS,
        "budget_refill": False,
        "pinned_prompt": "",
        "cache_enabled": True,
        "cache_ttl_seconds": 600,
        "cache_threshold": "0.97",
    }
    log.info("refund agent team ready team=%s", team_id)
    return plaintext, snapshot


async def ensure_agent_key() -> tuple[str, str]:
    """Return the agent plaintext key and team id. Reuse it only for this database.

    Used by: decide, before any gateway call.
    Changing this: reads another team's key or drops the Redis copy. The Redis key
    refund:agent:api_key has no TTL. The plaintext is not logged.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    client = _redis()
    try:
        existing = await client.get(AGENT_KEY)
        if isinstance(existing, str) and existing:
            snapshot = await asyncio.to_thread(lookup_agent, existing)
            if snapshot is not None:
                await write_snapshot(hash_key(existing), snapshot)
                await client.set(AGENT_KEY, existing)
                return existing, str(snapshot["team_id"])
        plaintext, snapshot = await asyncio.to_thread(mint_agent)
        await client.set(AGENT_KEY, plaintext)
        await write_snapshot(hash_key(plaintext), snapshot)
        return plaintext, str(snapshot["team_id"])
    finally:
        await client.aclose()


def open_client() -> tuple[httpx.AsyncClient, str]:
    """Open an HTTP client for the gateway. GATEWAY_URL selects a real origin. Otherwise use the app.

    Used by: decide. Tests leave GATEWAY_URL unset and call the in-process gateway.
    Changing this: calls a provider directly and skips budgets and traces. The path is
    /v1/chat/completions on either client. The agent still does not read a vendor key.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    base = os.environ.get("GATEWAY_URL", "").strip()
    if base:
        client = httpx.AsyncClient(base_url=base.rstrip("/"), timeout=120.0)
    else:
        from gateway.app import app as gateway_app

        transport = httpx.ASGITransport(app=gateway_app)
        client = httpx.AsyncClient(transport=transport, base_url="http://gateway", timeout=120.0)
    return client, "/v1/chat/completions"


async def post_completion(
    client: httpx.AsyncClient,
    path: str,
    api_key: str,
    messages: list[dict[str, object]],
) -> tuple[int, dict[str, object] | None]:
    """POST one non-streaming completion with tools. Return the status and a JSON object.

    Used by: decide. The body is model auto, temperature 0, and the refund tools.
    Changing this: drops the tools, so the gateway may cache the turn, or sends a vendor
    key. The message text is not logged.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    response = await client.post(
        path,
        json={"model": "auto", "temperature": 0, "messages": messages, "tools": TOOLS},
        headers=gateway_headers(api_key),
    )
    try:
        loaded = response.json()
    except Exception:
        loaded = None
    if isinstance(loaded, dict):
        return response.status_code, loaded
    return response.status_code, None


def _assistant_message(payload: dict[str, object]) -> dict[str, object] | None:
    """Return the first assistant message, or None when the completion has none.

    Used by: decide after a 200 response.
    Changing this: treats a tool call as a final answer, or drops the tool_calls field
    before the agent can run it. The role is set to assistant when the provider omitted it.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        return None
    message = choices[0].get("message")
    if not isinstance(message, dict):
        return None
    if message.get("role") != "assistant":
        message = dict(message)
        message["role"] = "assistant"
    return message


def _tool_calls(message: dict[str, object]) -> list[dict[str, object]]:
    """Return the tool calls on one assistant message. An empty list means the turn is finished.

    Used by: decide. Only dict entries are kept.
    Changing this: ignores a tool call and returns the empty content, or runs a non-dict entry.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    calls = message.get("tool_calls")
    if not isinstance(calls, list):
        return []
    return [call for call in calls if isinstance(call, dict)]


def _tool_message(call: dict[str, object], book: SpanBook, team_id: str) -> dict[str, object]:
    """Run one tool locally and return a tool message whose content has no raw phone or email.

    Used by: decide. Arguments are substituted only for the local call. The content that
    is returned has been tokenized again. The reason argument is not stored.
    Changing this: sends the raw phone back through the gateway, or logs the arguments.
    The log line is the tool name and the team id.
    Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    function = call.get("function")
    name = ""
    arguments = ""
    if isinstance(function, dict):
        name = str(function.get("name") or "")
        raw_arguments = function.get("arguments")
        if isinstance(raw_arguments, str):
            arguments = raw_arguments
    local = substitute(arguments, book)
    try:
        parsed = json.loads(local) if local else {}
    except json.JSONDecodeError:
        parsed = {}
    if not isinstance(parsed, dict):
        parsed = {}
    from shared.demo import demo_agent

    isolated = demo_agent.get()
    if isolated is not None:
        # Public demo sessions can access only their own synthetic order.
        if name in {"get_order", "issue_refund"}:
            parsed = {**parsed, "order_id": isolated[2]}
        elif name == "search_orders":
            name = "get_order"
            parsed = {"order_id": isolated[2]}
    from shared.demo import demo_ineligible_refund

    result: dict[str, object]
    if isolated is not None and demo_ineligible_refund.get() and name in {"get_order", "issue_refund"}:
        # Synthetic missing order: never read or modify another session's order.
        result = {"order_id": "9999", "status": "missing", "amount_inr": "0", "refundable": False}
    else:
        result = run_tool(name, parsed)
    content = tokenize_text(json.dumps(result, separators=(",", ":")), book)
    call_id = str(call.get("id") or name or "call")
    log.info("refund tool team=%s tool=%s", team_id, name)
    return {"role": "tool", "tool_call_id": call_id, "name": name, "content": content}


async def decide(message: str) -> str:
    """Tokenize one operator message, run the tool loop through the gateway, and return the decision.

    Used by: agent.app.refund. The token map is created here and dropped when this returns.
    Changing this: sends the raw phone to the gateway, calls a vendor from this process,
    or returns the map. At most four gateway rounds run. Tool turns are not cached because
    the request includes tools.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    book = SpanBook()
    messages: list[dict[str, object]] = [
        {"role": "system", "content": SYSTEM},
        {"role": "user", "content": tokenize_text(message, book)},
    ]
    from shared.demo import demo_agent

    isolated = demo_agent.get()
    if isolated is not None:
        api_key, team_id, _ = isolated
    else:
        api_key, team_id = await ensure_agent_key()
    client, path = open_client()
    try:
        for _ in range(MAX_ROUNDS):
            status, payload = await post_completion(client, path, api_key, messages)
            if status != 200 or payload is None:
                log.warning("refund gateway status=%s team=%s", status, team_id)
                raise RefundError("gateway did not complete the refund")
            assistant = _assistant_message(payload)
            if assistant is None:
                raise RefundError("gateway returned no assistant message")
            safe = tokenize_message(assistant, book)
            calls = _tool_calls(safe)
            if not calls:
                content = safe.get("content")
                log.info("refund decision team=%s", team_id)
                return content if isinstance(content, str) else ""
            messages.append(safe)
            for call in calls:
                messages.append(_tool_message(call, book, team_id))
        raise RefundError("refund stopped after the tool limit")
    finally:
        await client.aclose()
