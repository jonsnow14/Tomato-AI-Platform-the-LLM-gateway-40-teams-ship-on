"""Semantic cache lookup and replay.

An eligible request embeds once. A hit replays the stored completion. The worker
writes a new row after the response. Tool turns and text with a phone or a
redaction token never touch pgvector.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import re
import time
import uuid
from dataclasses import dataclass
from typing import Any

import psycopg

from shared.auth import TeamKey
from shared.embed import DIM, embed_text
from shared.traces import TraceDraft

log = logging.getLogger("gateway.cache")

JACCARD_MIN = 0.98
DEFAULT_THRESHOLD = 0.97
DEFAULT_TTL_SECONDS = 600

_TOKEN = re.compile(r"[A-Za-z0-9]+")
_PLACEHOLDER = re.compile(r"\[(?:PHONE|EMAIL|AADHAAR|PAN)(?:_\d+)?\]", re.IGNORECASE)
_PHONE = re.compile(r"(?<!\d)(?:\+91[\s-]?)?[6-9]\d{9}(?!\d)|(?<!\d)0[6-9]\d{9}(?!\d)")


@dataclass(frozen=True)
class CachePlan:
    """Identity and vector for one eligible request that can be stored on a miss.

    Used by: resolve_cache, lookup, and remember_store. The gateway keeps it on the trace
    draft and does not put it on the stream except as cache_store after a success.
    Changing this: drops a field the worker needs to insert, or lets a second team share a row.
    team_id, policy_key, and the two hashes are exact. Similarity runs only after they match.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """

    team_id: str
    user_text: str
    policy_key: str
    system_hash: str
    schema_hash: str
    embedding: list[float]
    ttl_seconds: int
    threshold: float


@dataclass(frozen=True)
class CacheHit:
    """A stored completion that cleared cosine, Jaccard, and the neighbor check.

    Used by: gateway.chat to reserve the stored cost and replay the answer.
    Changing this: replays the wrong text or charges a different token total than the row.
    The inr string is the stored provider cost.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """

    answer: str
    user_text: str
    prompt_tokens: int
    completion_tokens: int
    inr: str


@dataclass(frozen=True)
class Neighbor:
    """One nearest cache row, with its cosine similarity.

    Used by: decide. lookup builds these from the top two pgvector rows.
    Changing this: hides the second answer, so a clash is served, or drops the stored user
    text the Jaccard check compares.
    Test: `uv run pytest tests/test_cache.py::test_a_second_neighbor_with_a_different_answer_is_a_miss`.
    """

    user_text: str
    answer: str
    prompt_tokens: int
    completion_tokens: int
    inr: str
    similarity: float


def jaccard(left: str, right: str) -> float:
    """Return the token-set Jaccard of two strings. Both empty is 1.

    Used by: decide, before a close embedding is served. Tokens are case-insensitive
    runs of letters and digits.
    Changing this: lets "Refund order 1001" hit a stored "Refund order 1002". An order id,
    amount, or name that changes the token set must stay under 0.98.
    Test: `uv run pytest tests/test_cache.py::test_jaccard_rejects_an_order_id`.
    """
    a = {token.lower() for token in _TOKEN.findall(left)}
    b = {token.lower() for token in _TOKEN.findall(right)}
    if not a and not b:
        return 1.0
    if not a or not b:
        return 0.0
    return len(a & b) / len(a | b)


def blocked_text(text: str) -> bool:
    """Return whether text contains a redaction token or a raw Indian mobile number.

    Used by: eligible, so those requests skip the embedder, and by the worker, so a
    redacted message is not inserted.
    Changing this: stores a phone or a [PHONE] token, or rejects an ordinary order id.
    Numbered agent tokens such as [PHONE_1] count. The match is case-insensitive.
    Test: `uv run pytest tests/test_cache.py::test_phone_and_placeholders_are_not_eligible`.
    """
    if _PLACEHOLDER.search(text):
        return True
    return _PHONE.search(text) is not None


def temperature_ok(body: dict[str, object]) -> bool:
    """Return whether temperature is omitted or numeric 0.

    Used by: eligible. A positive temperature is a miss and does not query pgvector.
    Changing this: caches a sampled answer, or refuses a caller who omitted temperature.
    A boolean is not zero.
    Test: `uv run pytest tests/test_cache.py::test_phone_and_placeholders_are_not_eligible`.
    """
    if "temperature" not in body:
        return True
    value = body["temperature"]
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    return value == 0


def has_tools(body: dict[str, object]) -> bool:
    """Return whether the request carries a non-empty tools list.

    Used by: eligible. Tool traffic skips the embedder and pgvector.
    Changing this: caches a tool turn, or treats an empty tools list as a tool call.
    Test: `uv run pytest tests/test_cache.py::test_phone_and_placeholders_are_not_eligible`.
    """
    tools = body.get("tools")
    return isinstance(tools, list) and len(tools) > 0


def content_text(content: object) -> str:
    """Flatten a message content string or a list of text parts.

    Used by: role_text. Image parts and other objects contribute no text.
    Changing this: drops the user sentence the cache compares, or reads a non-text part as text.
    Test: `uv run pytest tests/test_cache.py::test_jaccard_rejects_an_order_id`.
    """
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for item in content:
            if isinstance(item, str):
                parts.append(item)
            elif isinstance(item, dict) and isinstance(item.get("text"), str):
                parts.append(str(item["text"]))
        return "\n".join(parts)
    return ""


def role_text(messages: object, role: str) -> str:
    """Join the content of every message with this role, separated by newlines.

    Used by: build_plan for the user text and the system-prompt hash.
    Changing this: hashes a user message as the system prompt, so a prompt edit still hits.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    if not isinstance(messages, list):
        return ""
    parts: list[str] = []
    for message in messages:
        if isinstance(message, dict) and message.get("role") == role:
            parts.append(content_text(message.get("content")))
    return "\n".join(parts)


def all_text(messages: object) -> str:
    """Join every message's text, in order.

    Used by: eligible, to scan the redacted request for a phone or a placeholder.
    Changing this: lets a phone in the system message through to the embedder.
    Test: `uv run pytest tests/test_cache.py::test_a_phone_is_a_miss_on_both_calls_and_is_not_stored`.
    """
    if not isinstance(messages, list):
        return ""
    parts: list[str] = []
    for message in messages:
        if isinstance(message, dict):
            parts.append(content_text(message.get("content")))
    return "\n".join(parts)


def _sha(text: str) -> str:
    """Return the hex sha256 of text.

    Used by: system_hash and schema_hash.
    Changing this: splits rows that should hit, or merges rows that should miss.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    return hashlib.sha256(text.encode()).hexdigest()


def system_hash(messages: object) -> str:
    """Hash the rendered system text. No system message hashes the empty string.

    Used by: build_plan. The hash is exact metadata, compared before cosine similarity.
    Changing this: lets two system prompts share a row. A prompt promotion changes the hash.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    return _sha(role_text(messages, "system"))


def schema_hash(body: dict[str, object]) -> str:
    """Hash the canonical JSON of response_format, or the empty string when it is absent.

    Used by: build_plan. Two schemas do not share a row even when the user text matches.
    Changing this: serves an answer that was produced for a different schema.
    Key order does not change the hash.
    Test: `uv run pytest tests/test_cache.py::test_jaccard_rejects_an_order_id`.
    """
    if "response_format" not in body or body.get("response_format") is None:
        return _sha("")
    raw = json.dumps(body["response_format"], sort_keys=True, separators=(",", ":"), default=str)
    return _sha(raw)


def policy_key(requested: str, policy: str) -> str:
    """Return model:<id> for a named model, or policy:<name> for auto and blank.

    Used by: build_plan. This is the pinned-model or policy half of the cache identity.
    Changing this: lets an auto call hit a row stored for a pinned model id.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    name = requested.strip()
    if name == "" or name == "auto":
        return "policy:" + (policy or "best_quality")
    return "model:" + name


def eligible(body: dict[str, object], team: TeamKey) -> bool:
    """Return whether this request may embed and query the cache.

    Used by: build_plan. A false result does not call the embedder and does not query pgvector.
    Changing this: caches tools, a warm temperature, a phone, or a team that turned cache off.
    The default team has cache on.
    Test: `uv run pytest tests/test_cache.py::test_phone_and_placeholders_are_not_eligible`.
    """
    if not team.cache_enabled:
        return False
    if not temperature_ok(body):
        return False
    if has_tools(body):
        return False
    return not blocked_text(all_text(body.get("messages")))


def _threshold(team: TeamKey) -> float:
    """Return the team's cosine threshold, or 0.97 when the snapshot value is unusable.

    Used by: build_plan.
    Changing this: serves a weak neighbor or refuses a row the team set to 0.97.
    Values outside 0 to 1 fall back to the default.
    Test: `uv run pytest tests/test_cache.py::test_a_second_neighbor_with_a_different_answer_is_a_miss`.
    """
    try:
        value = float(team.cache_threshold)
    except (TypeError, ValueError):
        return DEFAULT_THRESHOLD
    if value < 0 or value > 1:
        return DEFAULT_THRESHOLD
    return value


def vector_literal(values: list[float]) -> str:
    """Format a 384-float vector as the text pgvector casts with ::vector.

    Used by: lookup and insert_cache_row. The same rounding is used for the write and the read,
    so a stored vector matches the query vector.
    Changing this: makes an identical question look distant, or writes a vector of the wrong length.
    Test: `uv run pytest tests/test_cache.py::test_lookup_rejects_a_close_order_id`.
    """
    return "[" + ",".join(format(value, ".8f") for value in values) + "]"


def build_plan(body: dict[str, object], team: TeamKey, requested: str) -> CachePlan | None:
    """Embed an eligible request. Return None when it is ineligible or the embedder fails.

    Used by: resolve_cache, before any provider call.
    Changing this: embeds a phone number, or skips a normal temperature-omitted question.
    The vector is the user text only. The system text is the exact hash, not part of the vector.
    Test: `uv run pytest tests/test_cache.py::test_phone_and_placeholders_are_not_eligible`.
    """
    if not isinstance(body, dict) or not eligible(body, team):
        return None
    messages = body.get("messages")
    user_text = role_text(messages, "user")
    vector = embed_text(user_text)
    if vector is None or len(vector) != DIM:
        return None
    ttl = team.cache_ttl_seconds if team.cache_ttl_seconds >= 0 else DEFAULT_TTL_SECONDS
    from shared.providers import judge_mode

    key = policy_key(requested, team.policy)
    if judge_mode.get():
        key = "judge-mock:" + key
    return CachePlan(
        team_id=team.team_id,
        user_text=user_text,
        policy_key=key,
        system_hash=system_hash(messages),
        schema_hash=schema_hash(body),
        embedding=vector,
        ttl_seconds=ttl,
        threshold=_threshold(team),
    )


def decide(neighbors: list[Neighbor], user_text: str, threshold: float) -> CacheHit | None:
    """Serve the top neighbor only when cosine, Jaccard, and the second answer agree.

    Used by: lookup, after the team and metadata filter.
    Changing this: serves a row below 0.97, ignores an order-id change, or serves one of two
    close answers that disagree. A second neighbor under the threshold does not block the top hit.
    Test: `uv run pytest tests/test_cache.py::test_a_second_neighbor_with_a_different_answer_is_a_miss tests/test_cache.py::test_jaccard_rejects_an_order_id`.
    """
    if not neighbors:
        return None
    top = neighbors[0]
    if top.similarity < threshold or jaccard(user_text, top.user_text) < JACCARD_MIN:
        return None
    if len(neighbors) > 1:
        second = neighbors[1]
        if second.similarity >= threshold and second.answer != top.answer:
            return None
    return CacheHit(
        answer=top.answer,
        user_text=top.user_text,
        prompt_tokens=top.prompt_tokens,
        completion_tokens=top.completion_tokens,
        inr=top.inr,
    )


def lookup(plan: CachePlan) -> CacheHit | None:
    """Return a safe hit for this team, or None. A database error is a miss.

    Used by: resolve_cache. This SELECT is the only Postgres read on an eligible request.
    Changing this: drops the team filter, ignores expiry, or turns a database outage into a 500.
    The order is cosine distance. At most two rows are considered.
    Test: `uv run pytest tests/test_cache.py::test_lookup_rejects_a_close_order_id tests/test_cache.py::test_another_team_misses`.
    """
    literal = vector_literal(plan.embedding)
    try:
        with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=2) as conn:
            rows = conn.execute(
                """
                SELECT user_text, answer, prompt_tokens, completion_tokens, inr::text,
                       (1 - (embedding <=> %s::vector)) AS similarity
                FROM cache_entries
                WHERE team_id = %s::uuid
                  AND policy_key = %s
                  AND system_hash = %s
                  AND schema_hash = %s
                  AND expires_at > now()
                ORDER BY embedding <=> %s::vector
                LIMIT 2
                """,
                (
                    literal,
                    plan.team_id,
                    plan.policy_key,
                    plan.system_hash,
                    plan.schema_hash,
                    literal,
                ),
            ).fetchall()
    except Exception as exc:
        log.warning("cache lookup failed team=%s (%s)", plan.team_id, exc.__class__.__name__)
        return None
    neighbors: list[Neighbor] = []
    for row in rows:
        try:
            similarity = float(row[5])
            prompt = int(row[2])
            completion = int(row[3])
        except (TypeError, ValueError):
            continue
        neighbors.append(
            Neighbor(
                user_text=str(row[0]),
                answer=str(row[1]),
                prompt_tokens=max(0, prompt),
                completion_tokens=max(0, completion),
                inr=str(row[4] if row[4] is not None else "0"),
                similarity=similarity,
            )
        )
    return decide(neighbors, plan.user_text, plan.threshold)


def resolve_cache(
    body: dict[str, object],
    team: TeamKey,
    requested: str,
) -> tuple[CachePlan | None, CacheHit | None]:
    """Build a plan when the request is eligible, then look up a hit.

    Used by: gateway.chat.chat_completions after the prompt is rendered and before the provider.
    Changing this: queries pgvector for tools or a phone, or skips the lookup for a normal question.
    An ineligible request returns two Nones and does not embed.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate tests/test_cache.py::test_tools_are_not_stored`.
    """
    plan = build_plan(body, team, requested)
    if plan is None:
        return None, None
    return plan, lookup(plan)


def saw_tool_call(payload: dict[str, object]) -> bool:
    """Return whether a completion or one stream chunk carries a tool call.

    Used by: gateway.chat before it attaches a cache row. A tool call is not stored.
    Changing this: stores a tool-call completion, or refuses ordinary assistant text.
    finish_reason tool_calls counts, as does a tool_calls array on the message or delta.
    Test: `uv run pytest tests/test_cache.py::test_a_tool_call_response_is_not_stored`.
    """
    choices = payload.get("choices")
    if not isinstance(choices, list):
        return False
    for choice in choices:
        if not isinstance(choice, dict):
            continue
        if choice.get("finish_reason") == "tool_calls":
            return True
        for key in ("message", "delta"):
            part = choice.get(key)
            if isinstance(part, dict) and part.get("tool_calls"):
                return True
    return False


def remember_store(draft: TraceDraft, answer: str, tool_call: bool) -> None:
    """Attach cache_store on a successful eligible miss that finished with assistant text.

    Used by: gateway.chat after a provider success, before the trace is enqueued. The worker
    reads cache_store. A hit does not call this with a plan that should be stored again.
    Changing this: writes a tool call, a phone, or an empty answer, or drops the vector so the
    worker cannot insert the row. A failed later insert still does not fail the caller.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    plan = draft.cache_plan
    if not isinstance(plan, CachePlan):
        return
    if draft.cache_hit or draft.status != "success" or tool_call:
        return
    if not answer.strip() or not plan.user_text.strip():
        return
    if blocked_text(answer) or blocked_text(plan.user_text):
        return
    draft.cache_store = {
        "embedding": plan.embedding,
        "user_text": plan.user_text,
        "answer": answer,
        "prompt_tokens": draft.prompt_tokens,
        "completion_tokens": draft.completion_tokens,
        "inr": draft.inr,
        "policy_key": plan.policy_key,
        "system_hash": plan.system_hash,
        "schema_hash": plan.schema_hash,
        "ttl_seconds": plan.ttl_seconds,
    }


def _usage(prompt: int, completion: int) -> dict[str, int]:
    """Return an OpenAI usage object from stored token counts.

    Used by: completion_body and sse_chunks.
    Changing this: shows different totals than the stored provider usage.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    return {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": prompt + completion,
    }


def completion_body(
    request_id: str,
    model: str,
    answer: str,
    prompt_tokens: int,
    completion_tokens: int,
) -> dict[str, object]:
    """Return a non-streaming chat completion for a cache hit.

    Used by: gateway.chat when the client did not set stream. The id is the gateway request id.
    Changing this: breaks clients that read choices[0].message.content and usage.
    The finish reason is stop. Tool calls are not replayed.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    return {
        "id": f"chatcmpl-{request_id}",
        "object": "chat.completion",
        "created": int(time.time()),
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": answer},
                "finish_reason": "stop",
            }
        ],
        "usage": _usage(prompt_tokens, completion_tokens),
    }


def sse_chunks(
    request_id: str,
    model: str,
    answer: str,
    prompt_tokens: int,
    completion_tokens: int,
) -> list[bytes]:
    """Return SSE bytes for a cache hit: one content chunk, a usage chunk, then [DONE].

    Used by: gateway.chat when the client set stream. The bytes are a complete event stream.
    Changing this: omits [DONE] or drops the stored usage. The media type stays text/event-stream.
    Test: `uv run pytest tests/test_cache.py::test_a_stream_hit_replays_sse`.
    """
    created = int(time.time())
    base = f"chatcmpl-{request_id}"
    first = {
        "id": base,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [
            {
                "index": 0,
                "delta": {"role": "assistant", "content": answer},
                "finish_reason": None,
            }
        ],
    }
    second = {
        "id": base,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [],
        "usage": _usage(prompt_tokens, completion_tokens),
    }
    return [
        f"data: {json.dumps(first, separators=(',', ':'))}\n\n".encode(),
        f"data: {json.dumps(second, separators=(',', ':'))}\n\n".encode(),
        b"data: [DONE]\n\n",
    ]


def _whole(value: object, default: int = 0) -> int:
    """Return an int, or the default when the value is not a number.

    Used by: insert_cache_row for token counts and the TTL.
    Changing this: stores a negative token count or rejects a provider integer.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def _embedding(value: object) -> list[float] | None:
    """Return a finite 384-float vector, or None.

    Used by: insert_cache_row. The gateway put this list on the trace event.
    Changing this: writes a short vector, or drops a valid embedding so the next call misses.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    if not isinstance(value, list) or len(value) != DIM:
        return None
    values: list[float] = []
    for item in value:
        if isinstance(item, bool) or not isinstance(item, (int, float)):
            return None
        number = float(item)
        if number != number or number in {float("inf"), float("-inf")}:
            return None
        values.append(number)
    return values


def insert_cache_row(conn: psycopg.Connection[Any], event: dict[str, object]) -> None:
    """Insert one cache row from cache_store. A duplicate request id is a no-op.

    Used by: worker.consumer.insert_events, inside its own savepoint, after the trace insert.
    Changing this: writes another team's vector, stores a phone, or rolls back the trace when
    this insert fails. The caller catches a data error and still keeps the trace.
    A hit, an error, and a missing cache_store insert nothing.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate tests/test_cache.py::test_a_phone_is_a_miss_on_both_calls_and_is_not_stored`.
    """
    if event.get("cache_hit") or event.get("status") != "success":
        return
    store = event.get("cache_store")
    if not isinstance(store, dict):
        return
    try:
        request_id = str(uuid.UUID(str(event.get("request_id"))))
        team_id = str(uuid.UUID(str(event.get("team_id"))))
    except (TypeError, ValueError):
        return
    user_text = store.get("user_text")
    answer = store.get("answer")
    if not isinstance(user_text, str) or not isinstance(answer, str):
        return
    if not user_text.strip() or not answer.strip():
        return
    if blocked_text(user_text) or blocked_text(answer):
        return
    vector = _embedding(store.get("embedding"))
    if vector is None:
        return
    policy = store.get("policy_key")
    system = store.get("system_hash")
    schema = store.get("schema_hash")
    if not isinstance(policy, str) or not isinstance(system, str) or not isinstance(schema, str):
        return
    ttl = _whole(store.get("ttl_seconds"), DEFAULT_TTL_SECONDS)
    if ttl < 0:
        ttl = DEFAULT_TTL_SECONDS
    conn.execute(
        """
        INSERT INTO cache_entries (
            id, request_id, team_id, embedding, user_text, answer,
            prompt_tokens, completion_tokens, inr,
            policy_key, system_hash, schema_hash, expires_at
        )
        VALUES (
            %s, %s, %s, %s::vector, %s, %s,
            %s, %s, %s,
            %s, %s, %s, now() + (%s * interval '1 second')
        )
        ON CONFLICT (request_id) DO NOTHING
        """,
        (
            str(uuid.uuid4()),
            request_id,
            team_id,
            vector_literal(vector),
            user_text,
            answer,
            max(0, _whole(store.get("prompt_tokens"))),
            max(0, _whole(store.get("completion_tokens"))),
            str(store.get("inr") or "0"),
            policy,
            system,
            schema,
            ttl,
        ),
    )
