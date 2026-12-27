"""OpenAI-compatible chat completions. The gateway does not run tools.

A request walks the team policy. Redaction and a blocked-topic check run before
the cache and before any provider call. RPM and a budget hold also run before
any provider call. An eligible cache hit reserves the stored cost and skips the
provider. Chaos and an open breaker skip a provider before any network call.
A JSON schema is validated after the provider answers, with one repair call.
Retries stay on one provider until a token is sent, then the next provider is
called with a model id it lists. The trace is a best-effort Redis enqueue after
the outcome, not a Postgres insert on the hot path. A shadow model, when set,
is called only after the client response is closed.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import socket
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from email.utils import parsedate_to_datetime

import httpx
from fastapi import APIRouter, BackgroundTasks, Request
from fastapi.responses import JSONResponse, StreamingResponse
from starlette.types import Receive, Scope, Send


class _FastStreamResponse(StreamingResponse):
    """StreamingResponse without anyio.create_task_group overhead per stream."""

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        await send(
            {
                "type": "http.response.start",
                "status": self.status_code,
                "headers": self.raw_headers,
            }
        )
        async for chunk in self.body_iterator:
            if not isinstance(chunk, (bytes, memoryview)):
                chunk = chunk.encode(self.charset)
            await send({"type": "http.response.body", "body": chunk, "more_body": True})
        await send({"type": "http.response.body", "body": b"", "more_body": False})
        if self.background is not None:
            await self.background()

from gateway.shadow import schedule_shadow

from shared.auth import TeamKey, authenticate, snapshot_from_raw, snapshot_redis_key
from shared.breaker import (
    begin_call,
    latency_p50,
    quality_ranks,
    read_route_bundle,
    record_outcome,
    record_ttft,
    release_probe,
)
from shared.budgets import (
    BudgetUnavailable,
    Hold,
    apply_stored,
    apply_usage,
    release_hold,
    request_deadline_s,
    reserve,
    stored_milli,
)
from shared.cache import (
    CacheHit,
    completion_body,
    has_tools,
    remember_store,
    resolve_cache,
    saw_tool_call,
    sse_chunks,
)
from shared.errors import error_response
from shared.http_pool import HttpPool, HttpPoolError, HttpPoolTimeout, PooledResponse, upstream_pool
from shared.keys import hash_key, parse_bearer
from shared.prompts import apply_prompt
from shared.providers import Provider, load_providers
from shared.redact import redact_messages, redact_text, topic_blocked
from shared.routing import model_for, order_providers, pin_primary, retry_wait_s
from shared.schema import response_schema, schema_errors
from shared.traces import TraceDraft, emit_trace, inr_for, new_trace, take_messages
from shared.usage import store_usage

log = logging.getLogger("gateway.chat")

router = APIRouter()

ALLOWED_ROLES = {"system", "user", "assistant", "tool"}
FORWARDED = (
    "temperature",
    "top_p",
    "max_tokens",
    "max_completion_tokens",
    "n",
    "stop",
    "presence_penalty",
    "frequency_penalty",
    "logit_bias",
    "user",
    "response_format",
    "tools",
    "tool_choice",
    "parallel_tool_calls",
    "seed",
    "reasoning_effort",
)
MAX_RETRIES = 2
# Two backoffs plus jitter still fit after three full provider timeouts.
DEADLINE_PAD_S = 2.0
_NODELAY = [(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)]
_http_clients: dict[int, httpx.AsyncClient] = {}
PHASES: list[tuple[str, float]] = []


def _mark(label: str, started: float) -> None:
    """Record milliseconds since started when TOMATO_PHASE is set.

    Used by: chat_completions and _send during one overhead diagnosis.
    Changing this: leaves a slow sample without a phase split. The list stays empty unless
    the variable is 1, so a normal request does not append.
    Test: `uv run python -m scripts.load_overhead`.
    """
    if os.environ.get("TOMATO_PHASE") == "1":
        PHASES.append((label, (time.perf_counter() - started) * 1000))


def _upstream_client() -> httpx.AsyncClient:
    """Return the shared provider HTTP client for this event loop.

    Used by: _send. One pool keeps connections to the vendors.
    Changing this: opens a new TCP connection on every provider call. Fifty concurrent
    tool streams then spend their time on handshakes. Callers must not close this client.
    Per-request timeouts are set on the request. Nagle is off so a one-token stream is not
    held for a delayed ACK.
    Test: `uv run python -m scripts.load_overhead`.
    """
    loop_id = id(asyncio.get_running_loop())
    client = _http_clients.get(loop_id)
    if client is not None and not client.is_closed:
        return client
    client = httpx.AsyncClient(
        timeout=httpx.Timeout(60.0, connect=5.0),
        trust_env=False,
        transport=httpx.AsyncHTTPTransport(
            trust_env=False,
            limits=httpx.Limits(
                max_connections=100,
                max_keepalive_connections=100,
                keepalive_expiry=30.0,
            ),
            socket_options=_NODELAY,
        ),
    )
    _http_clients[loop_id] = client
    return client


def _outbound_body(body: dict[str, object], model: str, stream: bool, output_cap: int) -> dict[str, object]:
    """Build the JSON body sent to one provider. Force stream and
    stream_options.include_usage on a stream. Copy the reserved output cap into
    max_tokens. For gpt-6-luna with tools, set reasoning_effort to none when the client did not.

    Used by: _one_provider, once per attempt, and by the schema repair call. The client body is not
    forwarded whole. Message text is redacted again here. The count of that pass is not
    added, because chat_completions already counted the first pass.
    Changing this: drops a field the client sent, stops forcing include_usage, or sends raw PII.
    The contract test checks that a client include_usage of false is overwritten, and that
    only gpt-6-luna gains reasoning_effort.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider tests/test_gateway_contract.py::test_auto_uses_xai_default_and_a_known_model_stays_pinned`.
    """
    payload: dict[str, object] = {"model": model, "messages": body["messages"]}
    for key in FORWARDED:
        if key in body:
            payload[key] = body[key]
    # Chat-completions tool calls on this model require reasoning off.
    if payload.get("tools") and model == "gpt-6-luna" and "reasoning_effort" not in payload:
        payload["reasoning_effort"] = "none"
    if stream:
        payload["stream"] = True
        options = body.get("stream_options")
        merged = dict(options) if isinstance(options, dict) else {}
        merged["include_usage"] = True
        payload["stream_options"] = merged
    else:
        payload["stream"] = False
    payload["max_tokens"] = output_cap
    if "max_completion_tokens" in payload:
        payload["max_completion_tokens"] = output_cap
    messages = payload.get("messages")
    if isinstance(messages, list):
        redact_messages(messages)
    return payload


def _validate(body: object) -> JSONResponse | None:
    """Reject a completion body that is not an object, lacks a model or messages, uses a
    role outside system/user/assistant/tool, or has a bad stream or tools type. Return
    None when the body is acceptable.

    Used by: chat_completions after the JSON parse.
    Changing this: lets a bad body reach a provider, or rejects a role the contract allows. The
    developer role is rejected with invalid_message_role.
    Test: `uv run pytest tests/test_gateway_contract.py::test_bad_role_is_rejected tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
    if not isinstance(body, dict):
        return error_response(400, "Request body must be a JSON object", "invalid_request_error", "invalid_body")
    model = body.get("model")
    if not isinstance(model, str) or not model:
        return error_response(400, "model is required", "invalid_request_error", "missing_model")
    messages = body.get("messages")
    if not isinstance(messages, list) or not messages:
        return error_response(400, "messages is required", "invalid_request_error", "missing_messages")
    for message in messages:
        if not isinstance(message, dict) or message.get("role") not in ALLOWED_ROLES:
            return error_response(
                400,
                "message role must be system, user, assistant, or tool",
                "invalid_request_error",
                "invalid_message_role",
            )
    if "stream" in body and not isinstance(body["stream"], bool):
        return error_response(400, "stream must be a boolean", "invalid_request_error", "invalid_stream")
    if "tools" in body and not isinstance(body["tools"], list):
        return error_response(400, "tools must be a list", "invalid_request_error", "invalid_tools")
    return None


def chaos_target(header: str | None, names: set[str]) -> str | None:
    """Read X-Tomato-Chaos and return the first fail-provider name that is in the known
    set. Unknown names and other parts are ignored.

    Used by: chat_completions. tests/test_routing.py imports it and checks the parse directly. A
    match skips that provider before the breaker and before the network.
    Changing this: makes the chaos header hit the breaker or the network. The header must not record a
    failure and must not take the probe lock.
    Test: `uv run pytest tests/test_routing.py::test_a_known_model_is_pinned_and_retry_after_wins tests/test_routing.py::test_chaos_falls_back_and_the_next_call_still_prefers_the_policy`.
    """
    if not header:
        return None
    for part in header.split(","):
        piece = part.strip()
        if not piece.startswith("fail-provider="):
            continue
        name = piece.split("=", 1)[1].strip().lower()
        if name in names:
            return name
    return None


def _retry_after_s(header: str | None) -> float | None:
    """Parse a Retry-After header as seconds or as an HTTP date. Return None when it is
    missing or not a delay.

    Used by: _send, which stores the value on the attempt. retry_wait_s then uses it when it is
    shorter than the remaining deadline.
    Changing this: ignores a provider pause or treats a date as zero. The wait helper still caps the
    delay against the request deadline.
    Test: `uv run pytest tests/test_routing.py::test_a_known_model_is_pinned_and_retry_after_wins`.
    """
    if not header:
        return None
    text = header.strip()
    try:
        return max(0.0, float(text))
    except ValueError:
        pass
    try:
        parsed = parsedate_to_datetime(text)
    except (TypeError, ValueError, IndexError):
        return None
    if parsed is None:
        return None
    return max(0.0, parsed.timestamp() - time.time())


def _model_missing(data: object, raw: str) -> bool:
    """Return true when a provider 400 says the model does not exist, by error code or by
    phrases in the body.

    Used by: _classify. A true result is the model outcome, which retries once on this provider's
    policy default and does not count as a breaker failure.
    Changing this: either retries ordinary 400s, or falls through to the next provider with the same
    missing id. The missing-model swap must stay on the same vendor.
    Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once`.
    """
    blob = raw.lower()
    if isinstance(data, dict):
        err = data.get("error")
        if isinstance(err, dict):
            code = str(err.get("code") or "").lower()
            if code in {"model_not_found", "model_not_exist"}:
                return True
            blob = f"{blob} {str(err.get('message') or '').lower()}"
    return "does not exist" in blob or "model not found" in blob or "unknown model" in blob


def _classify(status: int, data: object, raw: str) -> str:
    """Label a provider HTTP status as retry (429, 5xx, and anything else unexpected),
    model (a 400 for a missing model), or client (other 4xx).

    Used by: _send, after it has read an error body.
    Changing this: changes whether the gateway retries, swaps the model, or returns the provider body
    to the client. A client outcome does not fall back and does not open the breaker.
    Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once tests/test_routing.py::test_other_4xx_is_final_and_does_not_count`.
    """
    if status in {401, 403}:
        return "fallback"
    if status == 429 or status >= 500:
        return "retry"
    if status == 400 and _model_missing(data, raw):
        return "model"
    if 400 <= status < 500:
        return "client"
    return "retry"


def _client_response(status: int, data: object) -> JSONResponse:
    """Return the provider JSON body at its status when the body is an object. Otherwise
    return a provider_error envelope at that status.

    Used by: _send for a client-class 4xx.
    Changing this: hides the provider's error code or wraps a JSON object the client should see
    unchanged. The other-4xx test expects the provider code invalid.
    Test: `uv run pytest tests/test_routing.py::test_other_4xx_is_final_and_does_not_count`.
    """
    if isinstance(data, dict):
        return JSONResponse(status_code=status, content=data)
    return error_response(status, "Provider request failed", "server_error", "provider_error")


def _sse_error() -> bytes:
    """Build one SSE event whose data is the provider_error object. There is no data:
    [DONE] after it.

    Used by: the stream generator inside _stream_response, after a mid-stream failure. The
    gateway does not call another provider once a token was sent.
    Changing this: changes the event a dropped stream yields. The dropped-stream test looks for
    provider_error in the body and for exactly one provider call.
    Test: `uv run pytest tests/test_routing.py::test_a_dropped_stream_does_not_call_the_next_provider`.
    """
    body = {"error": {"message": "Provider stream failed", "type": "server_error", "code": "provider_error"}}
    return f"data: {json.dumps(body)}\n\n".encode()


async def _sleep(seconds: float) -> None:
    """Sleep for the retry backoff. Tests replace gateway.chat._sleep with a no-op so they
    do not wait 200 ms and 800 ms.

    Used by: _one_provider, only between tries on the same provider, and only before the first
    client token.
    Changing this: makes the retry tests slow, or skips a backoff the deadline math counted on. Patch
    this name, not asyncio.sleep.
    Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once`.
    """
    await asyncio.sleep(seconds)


async def _remember(
    request_id: str,
    team: TeamKey,
    provider: Provider,
    requested: str,
    outbound: str,
    usage: object,
    usage_source: str = "provider",
) -> None:
    """Store the usage object when the response has an id and the usage value is an object.

    Used by: _settle after a non-stream completion and after a stream finishes. usage_source is
    provider or estimated.
    Changing this: stops the contract check that the stored usage equals the provider usage chunk, or
    writes invented counts when the provider sent none.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider tests/test_routing.py::test_stream_fallback_keeps_the_provider_usage`.
    """
    if not request_id or not isinstance(usage, dict):
        return
    try:
        await store_usage(
            request_id,
            team.team_id,
            provider.name,
            requested,
            outbound,
            usage,
            usage_source=usage_source,
        )
    except Exception as exc:
        log.warning("usage store failed (%s)", exc.__class__.__name__)


@dataclass
class _Attempt:
    """One upstream try: a kind, an optional client response, the open HTTP client and
    response for a stream, the start time, and Retry-After.

    Used by: _send returns it. _one_provider and _stream_response read it. kind is json, stream,
    client, retry, or model.
    Changing this: drops a field the next step needs. A stream attempt keeps the shared client.
    The generator closes only the upstream response.
    Test: `uv run pytest tests/test_routing.py::test_stream_fallback_keeps_the_provider_usage tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
    kind: str
    response: JSONResponse | None = None
    client: HttpPool | None = None
    upstream: PooledResponse | None = None
    started: float = 0.0
    retry_after: float | None = None


async def _send(
    provider: Provider,
    payload: dict[str, object],
    stream: bool,
    timeout_s: float,
) -> _Attempt:
    """POST {base}/chat/completions with the vendor key, always with stream=True on the
    HTTP call so the body can be closed on every path. Map timeouts and connect errors
    to retry.

    Used by: _one_provider, once per attempt. trust_env is false, so the process proxy is not
    used. The client is the shared pool from _upstream_client.
    Changing this: changes how failures are classified and whether streams stay open. Closing the
    shared client aborts every later provider call on this process. The vendor key must not
    be the team key. The timeout is per request because the four providers differ.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
    """
    budget = max(0.05, timeout_s)
    headers = {"Authorization": f"Bearer {provider.api_key}", "Content-Type": "application/json"}
    url = f"{provider.base_url}/chat/completions"
    client = upstream_pool()
    started = time.monotonic()
    t_send = time.perf_counter()
    try:
        response = await client.post_json(url, headers, payload, budget)
        _mark("httpx-send", t_send)
    except (HttpPoolTimeout, httpx.TimeoutException) as exc:
        _mark(f"send-{exc.__class__.__name__}", t_send)
        return _Attempt(kind="retry", started=started)
    except (HttpPoolError, httpx.HTTPError) as exc:
        _mark(f"send-{exc.__class__.__name__}", t_send)
        return _Attempt(kind="retry", started=started)

    if response.status_code >= 400:
        raw_bytes = await response.aread()
        await response.aclose()
        raw = raw_bytes.decode("utf-8", errors="replace")
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            data = None
        kind = _classify(response.status_code, data, raw)
        retry_after = _retry_after_s(response.headers.get("retry-after"))
        if kind == "client":
            return _Attempt(kind="client", response=_client_response(response.status_code, data), started=started)
        return _Attempt(kind=kind, started=started, retry_after=retry_after)

    if not stream:
        raw_bytes = await response.aread()
        await response.aclose()
        try:
            data = json.loads(raw_bytes)
        except json.JSONDecodeError:
            return _Attempt(kind="retry", started=started)
        if not isinstance(data, dict):
            return _Attempt(kind="retry", started=started)
        return _Attempt(
            kind="json",
            response=JSONResponse(status_code=response.status_code, content=data),
            started=started,
        )
    return _Attempt(kind="stream", client=client, upstream=response, started=started)


def _assistant_text(payload: dict[str, object]) -> str:
    """Join assistant content strings from a completion or one stream chunk.

    Used by: _settle, to estimate output tokens when the provider omits usage.
    Changing this: changes the estimated completion_tokens. Provider usage still wins when present.
    Test: `uv run pytest tests/test_budgets.py::test_stream_stores_provider_usage`.
    """
    choices = payload.get("choices")
    if not isinstance(choices, list):
        return ""
    parts: list[str] = []
    for choice in choices:
        if not isinstance(choice, dict):
            continue
        message = choice.get("message")
        if isinstance(message, dict) and isinstance(message.get("content"), str):
            parts.append(str(message["content"]))
        delta = choice.get("delta")
        if isinstance(delta, dict) and isinstance(delta.get("content"), str):
            parts.append(str(delta["content"]))
    return "".join(parts)


async def _settle(
    hold: Hold | None,
    team: TeamKey,
    provider: Provider,
    requested: str,
    outbound: str,
    provider_request_id: str,
    usage: object,
    output_text: str,
) -> tuple[str, dict[str, object]] | None:
    """Debit the hold from provider usage, or from a local estimate, and store that usage.

    Used by: _one_provider after a non-stream completion, and the stream generator in its finally
    block. A 503 leaves the hold for expiry and does not call this. The return value fills the trace.
    Changing this: charges an estimate when the provider sent usage, or leaves a finished call holding
    budget until the deadline plus 30 seconds.
    Test: `uv run pytest tests/test_budgets.py::test_stream_stores_provider_usage tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """
    if hold is None or hold.settled:
        return None
    charged = await apply_usage(hold, provider, outbound, usage, output_text)
    if charged is None:
        return None
    source, payload = charged
    request_id = provider_request_id or (hold.request_id if source == "estimated" else "")
    await _remember(request_id, team, provider, requested, outbound, payload, source)
    return source, payload


def _as_int(value: object) -> int:
    """Return a non-negative int, or 0 when the value is not a number.

    Used by: _note_charge for prompt and completion tokens on a trace.
    Changing this: stores a negative token count or drops a provider integer.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    try:
        number = int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0
    return max(0, number)


def _error_code(response: JSONResponse) -> str:
    """Read error.code from a JSON response, or return "error" when the body has none.

    Used by: chat_completions for a validation failure, and _one_provider for a client 4xx.
    Changing this: labels a trace with the wrong error type. The client body is unchanged.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    try:
        data = json.loads(response.body)
    except (TypeError, json.JSONDecodeError):
        return "error"
    err = data.get("error") if isinstance(data, dict) else None
    if isinstance(err, dict) and err.get("code"):
        return str(err["code"])
    return "error"


def _note_charge(
    draft: TraceDraft,
    provider: Provider,
    outbound: str,
    charged: tuple[str, dict[str, object]] | None,
    ttft_ms: int | None,
) -> None:
    """Copy the answering provider, model, tokens, and rupee cost onto the trace draft.

    Used by: _one_provider after a JSON completion, and the stream generator after _settle.
    Changing this: shows another model's price or drops the provider usage totals. Provider
    counts still win inside _settle.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    draft.provider = provider.name
    draft.outbound_model = outbound
    if ttft_ms is not None:
        draft.ttft_ms = ttft_ms
    if charged is None:
        return
    source, payload = charged
    draft.usage_source = source if source in {"provider", "estimated"} else "none"
    draft.prompt_tokens = _as_int(payload.get("prompt_tokens"))
    draft.completion_tokens = _as_int(payload.get("completion_tokens"))
    draft.inr = inr_for(provider, outbound, draft.prompt_tokens, draft.completion_tokens)


async def _release(hold: Hold | None) -> None:
    """Drop a hold without debiting, once.

    Used by: _one_provider when the provider returns a 4xx that is not a missing model.
    Changing this: keeps the reserved amount until expiry after a client error, or debits a call with
    no completion usage.
    Test: `uv run pytest tests/test_routing.py::test_other_4xx_is_final_and_does_not_count`.
    """
    if hold is None or hold.settled:
        return
    try:
        await release_hold(hold)
    except Exception as exc:
        log.warning("budget release failed (%s)", exc.__class__.__name__)
    hold.settled = True


def _stream_response(
    attempt: _Attempt,
    team: TeamKey,
    provider: Provider,
    requested: str,
    outbound: str,
    hold: Hold | None,
    draft: TraceDraft,
    background: BackgroundTasks | None = None,
) -> StreamingResponse:
    """Wrap an open provider stream as a StreamingResponse. Forward lines, copy usage from
    the chunks, and record the breaker outcome when the generator finishes.

    Used by: _one_provider when _send returns kind stream. The generator enqueues the trace
    after the last chunk.
    Changing this: buffers SSE, falls back after the first token, or skips the usage copy. A client
    disconnect is re-raised. A later provider is not called.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_forwards_tool_call_deltas tests/test_routing.py::test_a_dropped_stream_does_not_call_the_next_provider`.
    """
    assert attempt.client is not None
    assert attempt.upstream is not None
    response = attempt.upstream
    raw_chunks: list[bytes] = []
    state: dict[str, object] = {"failed": False, "first_at": None}

    async def finalize() -> None:
        request_id = ""
        usage: object = None
        output_text = ""
        toolish = False
        if raw_chunks:
            full = b"".join(raw_chunks)
            for raw_line in full.splitlines():
                if raw_line.startswith(b"data:"):
                    piece = raw_line[5:].strip()
                    if piece and piece != b"[DONE]":
                        try:
                            chunk = json.loads(piece)
                        except json.JSONDecodeError:
                            chunk = None
                        if isinstance(chunk, dict):
                            if chunk.get("id"):
                                request_id = str(chunk["id"])
                            if isinstance(chunk.get("usage"), dict):
                                usage = chunk["usage"]
                            output_text += _assistant_text(chunk)
                            if saw_tool_call(chunk):
                                toolish = True
        first_at = state["first_at"]
        failed = bool(state["failed"])
        ttft_ms = int((first_at - attempt.started) * 1000) if isinstance(first_at, float) else None

        async def _record() -> None:
            try:
                if failed:
                    await record_outcome(provider.name, "fail")
                else:
                    mark = first_at if isinstance(first_at, float) else time.monotonic()
                    await asyncio.gather(
                        record_outcome(provider.name, "ok"),
                        record_ttft(provider.name, int((mark - attempt.started) * 1000)),
                    )
            except Exception as exc:
                log.warning("stream outcome failed (%s)", exc.__class__.__name__)

        _, charged = await asyncio.gather(
            _record(),
            _settle(hold, team, provider, requested, outbound, request_id, usage, output_text),
        )
        _note_charge(draft, provider, outbound, charged, ttft_ms)
        if failed:
            draft.status = "error"
            draft.error_type = "provider_error"
        else:
            draft.status = "success"
            draft.error_type = None
        remember_store(draft, output_text, toolish)
        await emit_trace(draft)



    async def generate() -> AsyncIterator[bytes]:
        failed = False
        first_at: float | None = None
        try:
            async for raw_piece in response._iter_bytes():
                if not raw_piece:
                    continue
                if first_at is None:
                    first_at = time.monotonic()
                raw_chunks.append(raw_piece)
                yield raw_piece
        except (GeneratorExit, asyncio.CancelledError):
            raise
        except Exception as exc:
            failed = True
            log.warning("provider stream failed provider=%s (%s)", provider.name, exc.__class__.__name__)
            yield _sse_error()
        finally:
            state["failed"] = failed
            state["first_at"] = first_at
            await response.aclose()
            await finalize()

    headers = {"Cache-Control": "no-cache", "X-Accel-Buffering": "no"}
    if os.environ.get("TOMATO_LOAD_TEST") == "1":
        mock_time = response.headers.get("x-mock-handler-ms")
        if mock_time is not None:
            headers["X-Mock-Handler-Ms"] = mock_time
    return _FastStreamResponse(
        generate(),
        media_type="text/event-stream",
        headers=headers,
    )


def _record_messages(draft: TraceDraft, body: object) -> None:
    """Redact message text and copy that text onto the trace.

    Used by: chat_completions after validation, after a prompt error, and after a rendered prompt.
    Changing this: stores a phone or email on the trace, or counts a second pass as new redactions.
    A second call on text that is already redacted adds zero. Numbered agent tokens stay.
    Test: `uv run pytest tests/test_judge.py::test_pii_is_absent_from_the_recorded_body tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    messages = body.get("messages") if isinstance(body, dict) else None
    draft.pii_redactions += redact_messages(messages)
    take_messages(draft, body)


def _repair_note(schema: dict[str, object], errors: list[str]) -> str:
    """Build the user message for the one schema repair call.

    Used by: _repair_completion. The note contains the schema and the validator errors.
    Changing this: hides the errors from the repair model, or pastes the raw assistant text
    into the note. The caller redacts the note before it is sent.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json`.
    """
    return (
        "The previous answer did not match the JSON schema.\n"
        "Schema: " + json.dumps(schema, sort_keys=True, default=str) + "\n"
        "Validator errors: " + "; ".join(errors) + "\n"
        "Return only JSON that matches the schema."
    )


def _with_schema_error(parsed: dict[str, object]) -> dict[str, object]:
    """Return a copy of the provider completion with an error field added.

    Used by: _repair_completion when the repair is missing or still invalid.
    Changing this: drops the original choices, or returns a gateway 400 instead of the body
    the client can read. The trace is still written for that completion.
    Test: `uv run pytest tests/test_judge.py::test_a_failed_schema_repair_adds_an_error`.
    """
    copied = dict(parsed)
    copied["error"] = {
        "message": "Response did not match the schema",
        "type": "invalid_request_error",
        "code": "schema_invalid",
    }
    return copied


async def _repair_completion(
    body: dict[str, object],
    provider: Provider,
    model: str,
    output_cap: int,
    deadline: float,
    parsed: dict[str, object],
    draft: TraceDraft,
) -> dict[str, object]:
    """Validate assistant text against the request schema. On failure, call the provider once more.

    Used by: _one_provider when response_format carries a JSON schema. A match returns the
    original completion. A repair that matches returns the repair completion. Anything else
    returns the original plus an error field.
    Changing this: skips the repair, repairs more than once, or sends the repair note without
    redaction. The repair uses the same provider and model and is not streamed.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json tests/test_judge.py::test_a_failed_schema_repair_adds_an_error`.
    """
    schema = response_schema(body)
    if schema is None:
        return parsed
    errors = schema_errors(_assistant_text(parsed), schema)
    if not errors:
        return parsed
    note, count = redact_text(_repair_note(schema, errors))
    draft.pii_redactions += count
    messages = body.get("messages")
    copied = list(messages) if isinstance(messages, list) else []
    repair_body = dict(body)
    repair_body["messages"] = [*copied, {"role": "user", "content": note}]
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        return _with_schema_error(parsed)
    payload = _outbound_body(repair_body, model, False, output_cap)
    attempt = await _send(provider, payload, False, min(provider.timeout_s, remaining))
    if attempt.kind != "json" or attempt.response is None:
        return _with_schema_error(parsed)
    try:
        repaired = json.loads(attempt.response.body)
    except (TypeError, json.JSONDecodeError):
        repaired = None
    if not isinstance(repaired, dict):
        return _with_schema_error(parsed)
    if schema_errors(_assistant_text(repaired), schema):
        return _with_schema_error(parsed)
    return repaired


async def _schema_stream(
    parsed: dict[str, object],
    text: str,
    toolish: bool,
    team: TeamKey,
    provider: Provider,
    requested: str,
    model: str,
    hold: Hold | None,
    draft: TraceDraft,
    started: float,
    usage: object,
    provider_id: str,
) -> StreamingResponse:
    """Settle a buffered schema completion and emit one clean SSE sequence.

    Used by: _one_provider when the client asked for a stream and the request has a JSON schema.
    The provider call was not streamed. The client does not see the broken JSON.
    Changing this: proxies the provider stream, or omits the settled usage from the SSE usage chunk.
    The trace is enqueued when the generator finishes.
    Test: `uv run pytest tests/test_judge.py::test_stream_schema_repair_emits_one_clean_sequence`.
    """
    ttft_ms = int((time.monotonic() - started) * 1000)
    charged = await _settle(hold, team, provider, requested, model, provider_id, usage, text)
    _note_charge(draft, provider, model, charged, ttft_ms)
    draft.status = "success"
    draft.error_type = None
    remember_store(draft, text, toolish)
    prompt_tokens = draft.prompt_tokens
    completion_tokens = draft.completion_tokens

    async def generate() -> AsyncIterator[bytes]:
        """Yield the repaired SSE chunks, then enqueue the trace.

        Used by: the StreamingResponse returned by _schema_stream.
        Changing this: emits the broken provider JSON, or skips the trace for a schema stream.
        Test: `uv run pytest tests/test_judge.py::test_stream_schema_repair_emits_one_clean_sequence`.
        """
        try:
            for chunk in sse_chunks(draft.request_id, model, text, prompt_tokens, completion_tokens):
                yield chunk
        finally:
            await emit_trace(draft)

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


async def _one_provider(
    body: dict[str, object],
    team: TeamKey,
    provider: Provider,
    requested: str,
    policy: str,
    stream: bool,
    deadline: float,
    probing: bool,
    output_cap: int,
    hold: Hold | None,
    draft: TraceDraft,
    background: BackgroundTasks | None = None,
) -> JSONResponse | StreamingResponse | None:
    """Try one provider until it returns a client response, exhausts two retries, swaps a
    missing model once, or runs out of deadline. Return None to move to the next
    provider. Fill the trace draft with the provider, model, and usage on a response.

    Used by: chat_completions, once per provider that has a key and is not skipped by chaos or
    the breaker.
    Changing this: changes retry, fallback, and breaker accounting for one hop. A 4xx other than a
    missing model returns immediately. A missing model does not count as a failure.
    After the first streamed token the stream helper owns the outcome and the trace enqueue.
    A JSON schema is buffered, including when the client asked for a stream, and repaired once.
    Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once tests/test_routing.py::test_other_4xx_is_final_and_does_not_count`.
    """
    model = model_for(provider, requested, policy)
    swapped = False
    retries = 0
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if probing:
                await release_probe(provider.name)
            return None
        schema = response_schema(body)
        use_stream = stream and schema is None
        payload = _outbound_body(body, model, use_stream, output_cap)
        log.info(
            "completion team=%s provider=%s requested=%s outbound=%s stream=%s",
            team.team_id,
            provider.name,
            requested,
            model,
            use_stream,
        )
        attempt = await _send(provider, payload, use_stream, min(provider.timeout_s, remaining))
        if attempt.kind == "json" and attempt.response is not None:
            await record_outcome(provider.name, "ok")
            await record_ttft(provider.name, int((time.monotonic() - attempt.started) * 1000))
            data = attempt.response.body
            try:
                parsed = json.loads(data)
            except json.JSONDecodeError:
                parsed = None
            if schema is not None and isinstance(parsed, dict):
                parsed = await _repair_completion(
                    body,
                    provider,
                    model,
                    output_cap,
                    deadline,
                    parsed,
                    draft,
                )
            text = _assistant_text(parsed) if isinstance(parsed, dict) else ""
            toolish = saw_tool_call(parsed) if isinstance(parsed, dict) else False
            usage = parsed.get("usage") if isinstance(parsed, dict) else None
            provider_id = str(parsed.get("id") or "") if isinstance(parsed, dict) else ""
            if stream and schema is not None and isinstance(parsed, dict):
                return await _schema_stream(
                    parsed,
                    text,
                    toolish,
                    team,
                    provider,
                    requested,
                    model,
                    hold,
                    draft,
                    attempt.started,
                    usage,
                    provider_id,
                )
            charged = await _settle(hold, team, provider, requested, model, provider_id, usage, text)
            _note_charge(draft, provider, model, charged, int((time.monotonic() - attempt.started) * 1000))
            draft.status = "success"
            draft.error_type = None
            remember_store(draft, text, toolish)
            if schema is not None and isinstance(parsed, dict):
                return JSONResponse(content=parsed)
            return attempt.response
        if attempt.kind == "stream":
            return _stream_response(attempt, team, provider, requested, model, hold, draft, background)
        if attempt.kind == "client" and attempt.response is not None:
            if probing:
                await release_probe(provider.name)
            await _release(hold)
            draft.provider = provider.name
            draft.outbound_model = model
            draft.status = "error"
            draft.error_type = _error_code(attempt.response)
            return attempt.response
        if attempt.kind == "model":
            # A missing model is not a breaker failure. Retry once on this provider's default.
            if not swapped:
                swapped = True
                default = provider.default_model(policy)
                if default != model:
                    model = default
                    continue
            if probing:
                await release_probe(provider.name)
            return None
        await record_outcome(provider.name, "fail")
        probing = False
        if attempt.kind == "fallback" or swapped:
            return None
        retries += 1
        if retries > MAX_RETRIES:
            return None
        remaining = deadline - time.monotonic()
        wait = retry_wait_s(retries, attempt.retry_after, remaining)
        if wait is None:
            return None
        await _sleep(wait)


async def _replay_hit(
    hit: CacheHit,
    team: TeamKey,
    body: dict[str, object],
    requested: str,
    stream: bool,
    draft: TraceDraft,
    deadline_s: float,
) -> JSONResponse | StreamingResponse:
    """Reserve the stored cost, replay the completion, and mark the trace as a cache hit.

    Used by: chat_completions when the cache lookup returns a hit. The provider is not called.
    Changing this: calls a vendor for a repeated question, charges the 512-token estimate, or
    omits cache_hit on the trace. RPM still applies. A 429 does not replay. The stored inr is
    what the hold reconciles to.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate tests/test_cache.py::test_a_stream_hit_replays_sse tests/test_cache.py::test_a_hit_reserves_the_stored_cost`.
    """
    milli = stored_milli(hit.inr)
    tokens = max(0, hit.prompt_tokens) + max(0, hit.completion_tokens)
    try:
        decision = await reserve(
            team,
            body,
            [],
            requested,
            deadline_s,
            fixed=(milli, tokens, max(0, hit.completion_tokens)),
            fixed_input=max(0, hit.prompt_tokens),
        )
    except BudgetUnavailable:
        draft.error_type = "budget_unavailable"
        await emit_trace(draft)
        return error_response(503, "Budget check failed", "server_error", "budget_unavailable")
    if decision.kind == "rpm":
        log.info("rpm rejected team=%s key=%s", team.team_id, team.key_id)
        draft.error_type = "rate_limit_exceeded"
        await emit_trace(draft)
        return error_response(
            429,
            "Rate limit exceeded",
            "rate_limit_exceeded",
            "rate_limit_exceeded",
            headers={"Retry-After": str(decision.retry_after)},
        )
    if decision.kind != "ok" or decision.hold is None:
        log.info("budget rejected team=%s", team.team_id)
        draft.error_type = "budget_exceeded"
        await emit_trace(draft)
        return error_response(429, "Team budget exceeded", "budget_exceeded", "budget_exceeded")
    await apply_stored(decision.hold, hit.prompt_tokens, hit.completion_tokens, hit.inr)
    draft.cache_hit = True
    draft.status = "success"
    draft.error_type = None
    draft.prompt_tokens = max(0, hit.prompt_tokens)
    draft.completion_tokens = max(0, hit.completion_tokens)
    draft.inr = hit.inr
    draft.usage_source = "provider"
    draft.outbound_model = "" if requested == "auto" else requested
    log.info("cache hit team=%s", team.team_id)
    if stream:

        async def generate() -> AsyncIterator[bytes]:
            """Yield the stored SSE chunks, then enqueue the cache-hit trace.

            Used by: the StreamingResponse returned by _replay_hit.
            Changing this: drops [DONE] or skips the trace for a replayed stream.
            The provider is not contacted.
            Test: `uv run pytest tests/test_cache.py::test_a_stream_hit_replays_sse`.
            """
            try:
                for chunk in sse_chunks(
                    draft.request_id,
                    requested,
                    hit.answer,
                    draft.prompt_tokens,
                    draft.completion_tokens,
                ):
                    yield chunk
            finally:
                await emit_trace(draft)

        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
        )
    await emit_trace(draft)
    return JSONResponse(
        completion_body(
            draft.request_id,
            requested,
            hit.answer,
            draft.prompt_tokens,
            draft.completion_tokens,
        )
    )


async def _route_bundle(
    header: str | None,
    names: list[str],
) -> tuple[dict[str, object] | None, dict[str, float], dict[str, float], dict[str, str]] | None:
    """Load the snapshot, latency, quality, and breaker states in one Redis round trip.

    Used by: chat_completions, before authenticate. A missing bearer returns None without
    calling Redis. A Redis error returns None so the caller uses the separate reads.
    Changing this: makes auth and routing each open their own round trip again. The reserve
    script stays separate, because it needs the team id inside the snapshot. Do not log the key.
    Test: `uv run pytest tests/test_routing.py tests/test_gateway_contract.py`.
    """
    token = parse_bearer(header)
    if token is None:
        return None
    try:
        raw, latency, quality, states = await read_route_bundle(snapshot_redis_key(hash_key(token)), names)
        return snapshot_from_raw(raw), latency, quality, states
    except Exception as exc:
        log.warning("route bundle failed (%s)", exc.__class__.__name__)
        return None


async def _provider_gate(name: str, states: dict[str, str] | None) -> str:
    """Return call, probe, or skip. A closed breaker was already read in the route bundle.

    Used by: chat_completions, before _one_provider. Chaos does not call this.
    Changing this: calls begin_call when the bundled state is already closed, or skips the
    probe script while the breaker is open. An open or half-open state still runs begin_call.
    A missing bundle always runs begin_call. The closed path does not take the probe lock.
    Test: `uv run pytest tests/test_routing.py::test_a_failed_probe_doubles_the_open_window tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
    """
    if states is not None and states.get(name, "") in {"", "closed"}:
        return "call"
    return await begin_call(name)


async def chat_completions(request: Request) -> JSONResponse | StreamingResponse:
    """Handle POST /v1/chat/completions: authenticate, validate, order providers, and walk
    them until one responds. The route uses response_model=None because the result is
    either JSON or a stream. RPM and budget are checked before any provider call.
    A trace is enqueued after the outcome, with a 5 ms Redis budget. A named prompt is
    rendered into the system message, then message text is redacted, then a blocked topic
    returns 400 policy_violation. An eligible cache lookup runs before the provider. A hit
    replays the stored completion and does not call a vendor. A JSON schema is repaired once.
    A shadow model is queued after a successful response and is not part of that response.

    Used by: the gateway app, through the router included from gateway.app. Caddy sends /v1/* to
    this process.
    Changing this: changes the public completion contract. A tiny rpm returns 429 rate_limit_exceeded.
    A tiny budget returns 429 budget_exceeded. A blocked topic returns 400 policy_violation and
    does not call a provider or write the cache. A missing named prompt is 400 prompt_not_found
    and does not call a provider. All providers unconfigured and none failed is 503
    provider_not_configured. Any skip, retry exhaustion, or open breaker makes the final
    503 providers_unavailable. The trace stores redacted messages. The trace insert stays off this path.
    Test: `uv run pytest tests/test_gateway_contract.py tests/test_routing.py tests/test_traces.py tests/test_prompts.py tests/test_cache.py tests/test_judge.py tests/test_shadow.py`.
    """
    phase_t0 = time.perf_counter()
    background: BackgroundTasks | None = None
    header = request.headers.get("authorization")
    providers = load_providers()
    names = [provider.name for provider in providers]
    raw_body = await request.body()
    bundle = await _route_bundle(header, names)
    if bundle is None:
        team, auth_error = await authenticate(header)
        latency = None
        quality = None
        breaker_states = None
    else:
        snapshot, latency, quality, breaker_states = bundle
        team, auth_error = await authenticate(header, snapshot, from_cache=True)
    _mark("auth", phase_t0)
    if auth_error == "missing_api_key":
        return error_response(401, "Missing API key", "invalid_request_error", "missing_api_key")
    if auth_error is not None or team is None:
        return error_response(401, "Invalid API key", "invalid_request_error", "invalid_api_key")

    started = time.monotonic()
    draft = new_trace(team.team_id, team.key_id, team.policy, started)
    try:
        body = json.loads(raw_body)
    except Exception:
        draft.error_type = "invalid_json"
        await emit_trace(draft)
        return error_response(400, "Request body must be JSON", "invalid_request_error", "invalid_json")
    invalid = _validate(body)
    if invalid is not None:
        draft.requested_model = str(body.get("model") or "") if isinstance(body, dict) else ""
        _record_messages(draft, body)
        draft.error_type = _error_code(invalid)
        await emit_trace(draft)
        return invalid

    requested = str(body["model"])
    draft.requested_model = requested
    prompt_error = await apply_prompt(body, team, request.headers.get("x-tomato-prompt"))
    if prompt_error is not None:
        _record_messages(draft, body)
        draft.error_type = _error_code(prompt_error)
        await emit_trace(draft)
        return prompt_error
    stream = bool(body.get("stream"))
    _record_messages(draft, body)
    if topic_blocked(body.get("messages"), team.blocked_topics):
        draft.status = "error"
        draft.error_type = "policy_violation"
        await emit_trace(draft)
        return error_response(
            400,
            "Request blocked by team policy",
            "policy_violation",
            "policy_violation",
        )
    chaos = chaos_target(request.headers.get("x-tomato-chaos"), set(names))
    draft.breaker_bypassed = chaos is not None
    if latency is None:
        latency = await latency_p50(names)
    if quality is None:
        quality = await quality_ranks()
    order = pin_primary(order_providers(providers, team.policy, latency, quality), requested)
    timeout_s = max(provider.timeout_s for provider in providers) if providers else 60.0
    deadline_s = request_deadline_s(timeout_s, MAX_RETRIES, DEADLINE_PAD_S)
    deadline = time.monotonic() + deadline_s
    candidates = [provider for provider in order if provider.api_key and provider.name != chaos]
    if has_tools(body):
        plan, hit = None, None
    else:
        plan, hit = await asyncio.to_thread(resolve_cache, body, team, requested)
    if hit is not None:
        replayed = await _replay_hit(hit, team, body, requested, stream, draft, deadline_s)
        if team.shadow_model:
            background = BackgroundTasks()
            schedule_shadow(background, team, body, draft.request_id, replayed)
            if background.tasks:
                replayed.background = background
        return replayed
    draft.cache_plan = plan
    hold: Hold | None = None
    cap = 512
    if candidates:
        try:
            decision = await reserve(team, body, candidates, requested, deadline_s)
        except BudgetUnavailable:
            draft.error_type = "budget_unavailable"
            await emit_trace(draft)
            return error_response(503, "Budget check failed", "server_error", "budget_unavailable")
        if decision.kind == "rpm":
            log.info("rpm rejected team=%s key=%s", team.team_id, team.key_id)
            draft.error_type = "rate_limit_exceeded"
            await emit_trace(draft)
            return error_response(
                429,
                "Rate limit exceeded",
                "rate_limit_exceeded",
                "rate_limit_exceeded",
                headers={"Retry-After": str(decision.retry_after)},
            )
        if decision.kind != "ok" or decision.hold is None:
            log.info("budget rejected team=%s", team.team_id)
            draft.error_type = "budget_exceeded"
            await emit_trace(draft)
            return error_response(429, "Team budget exceeded", "budget_exceeded", "budget_exceeded")
        hold = decision.hold
        cap = hold.output_cap
        _mark("reserve", phase_t0)
    saw_unconfigured = False
    saw_failure = False
    skipped: list[str] = []

    for provider in order:
        if provider.name == chaos:
            log.info("chaos skip provider=%s team=%s", provider.name, team.team_id)
            skipped.append(provider.name)
            continue
        if not provider.api_key:
            saw_unconfigured = True
            continue
        gate = await _provider_gate(provider.name, breaker_states)
        _mark("breaker", phase_t0)
        if gate == "skip":
            log.info("breaker skip provider=%s team=%s", provider.name, team.team_id)
            saw_failure = True
            skipped.append(provider.name)
            continue
        outcome = await _one_provider(
            body,
            team,
            provider,
            requested,
            team.policy,
            stream,
            deadline,
            probing=gate == "probe",
            output_cap=cap,
            hold=hold,
            draft=draft,
            background=background,
        )
        if outcome is not None:
            if skipped:
                draft.fallback_from = skipped[0]
            if not isinstance(outcome, StreamingResponse):
                await emit_trace(draft)
            if team.shadow_model:
                background = BackgroundTasks()
                schedule_shadow(background, team, body, draft.request_id, outcome)
                if background.tasks:
                    outcome.background = background
            _mark("returned", phase_t0)
            return outcome
        saw_failure = True
        skipped.append(provider.name)

    if skipped:
        if not draft.provider:
            draft.provider = skipped[-1]
        if len(skipped) > 1:
            draft.fallback_from = skipped[0]
    if saw_unconfigured and not saw_failure:
        draft.error_type = "provider_not_configured"
        await emit_trace(draft)
        return error_response(503, "No provider is configured", "server_error", "provider_not_configured")
    draft.error_type = "providers_unavailable"
    await emit_trace(draft)
    return error_response(503, "All providers failed", "server_error", "providers_unavailable")

router.add_route("/v1/chat/completions", chat_completions, methods=["POST"])
