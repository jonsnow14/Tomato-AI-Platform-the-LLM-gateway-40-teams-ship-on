"""OpenAI-compatible chat completions. The gateway does not run tools.

A request walks the team policy. Chaos and an open breaker skip a provider
before any network call. Retries stay on one provider until a token is sent,
then the next provider is called with a model id it lists.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from email.utils import parsedate_to_datetime

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, StreamingResponse

from shared.auth import TeamKey, authenticate
from shared.breaker import begin_call, latency_p50, quality_ranks, record_outcome, record_ttft, release_probe
from shared.errors import error_response
from shared.providers import Provider, load_providers
from shared.routing import model_for, order_providers, pin_primary, retry_wait_s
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


def _outbound_body(body: dict[str, object], model: str, stream: bool) -> dict[str, object]:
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
    return payload


def _validate(body: object) -> JSONResponse | None:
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
    if status == 429 or status >= 500:
        return "retry"
    if status == 400 and _model_missing(data, raw):
        return "model"
    if 400 <= status < 500:
        return "client"
    return "retry"


def _client_response(status: int, data: object) -> JSONResponse:
    if isinstance(data, dict):
        return JSONResponse(status_code=status, content=data)
    return error_response(status, "Provider request failed", "server_error", "provider_error")


def _sse_error() -> bytes:
    body = {"error": {"message": "Provider stream failed", "type": "server_error", "code": "provider_error"}}
    return f"data: {json.dumps(body)}\n\n".encode()


async def _sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


async def _remember(
    request_id: str,
    team: TeamKey,
    provider: Provider,
    requested: str,
    outbound: str,
    usage: object,
) -> None:
    if not request_id or not isinstance(usage, dict):
        return
    try:
        await store_usage(request_id, team.team_id, provider.name, requested, outbound, usage)
    except Exception as exc:
        log.warning("usage store failed (%s)", exc.__class__.__name__)


@dataclass
class _Attempt:
    kind: str
    response: JSONResponse | None = None
    client: httpx.AsyncClient | None = None
    upstream: httpx.Response | None = None
    started: float = 0.0
    retry_after: float | None = None


async def _send(
    provider: Provider,
    payload: dict[str, object],
    stream: bool,
    timeout_s: float,
) -> _Attempt:
    budget = max(0.05, timeout_s)
    timeout = httpx.Timeout(budget, connect=min(5.0, budget))
    headers = {"Authorization": f"Bearer {provider.api_key}", "Content-Type": "application/json"}
    url = f"{provider.base_url}/chat/completions"
    client = httpx.AsyncClient(timeout=timeout, trust_env=False)
    started = time.monotonic()
    try:
        response = await client.send(
            client.build_request("POST", url, headers=headers, json=payload),
            stream=True,
        )
    except httpx.TimeoutException:
        await client.aclose()
        return _Attempt(kind="retry", started=started)
    except httpx.HTTPError:
        await client.aclose()
        return _Attempt(kind="retry", started=started)

    if response.status_code >= 400:
        raw_bytes = await response.aread()
        await response.aclose()
        await client.aclose()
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
        await client.aclose()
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


def _stream_response(
    attempt: _Attempt,
    team: TeamKey,
    provider: Provider,
    requested: str,
    outbound: str,
) -> StreamingResponse:
    assert attempt.client is not None
    assert attempt.upstream is not None
    response = attempt.upstream
    client = attempt.client

    async def generate() -> AsyncIterator[bytes]:
        request_id = ""
        usage: object = None
        failed = False
        first_at: float | None = None
        try:
            async for line in response.aiter_lines():
                if line.startswith("data:"):
                    piece = line[5:].strip()
                    if piece and piece != "[DONE]":
                        if first_at is None:
                            first_at = time.monotonic()
                        try:
                            chunk = json.loads(piece)
                        except json.JSONDecodeError:
                            chunk = None
                        if isinstance(chunk, dict):
                            if chunk.get("id"):
                                request_id = str(chunk["id"])
                            if isinstance(chunk.get("usage"), dict):
                                usage = chunk["usage"]
                yield (line + "\n").encode()
        except (GeneratorExit, asyncio.CancelledError):
            raise
        except Exception as exc:
            failed = True
            log.warning("provider stream failed provider=%s (%s)", provider.name, exc.__class__.__name__)
            yield _sse_error()
        finally:
            try:
                if failed:
                    await record_outcome(provider.name, "fail")
                else:
                    await record_outcome(provider.name, "ok")
                    mark = first_at if first_at is not None else time.monotonic()
                    await record_ttft(provider.name, int((mark - attempt.started) * 1000))
            except Exception as exc:
                log.warning("stream outcome failed (%s)", exc.__class__.__name__)
            await _remember(request_id, team, provider, requested, outbound, usage)
            await response.aclose()
            await client.aclose()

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
) -> JSONResponse | StreamingResponse | None:
    """Return a client response, or None when this provider is exhausted."""
    model = model_for(provider, requested, policy)
    swapped = False
    retries = 0
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            if probing:
                await release_probe(provider.name)
            return None
        payload = _outbound_body(body, model, stream)
        log.info(
            "completion team=%s provider=%s requested=%s outbound=%s stream=%s",
            team.team_id,
            provider.name,
            requested,
            model,
            stream,
        )
        attempt = await _send(provider, payload, stream, min(provider.timeout_s, remaining))
        if attempt.kind == "json" and attempt.response is not None:
            await record_outcome(provider.name, "ok")
            await record_ttft(provider.name, int((time.monotonic() - attempt.started) * 1000))
            data = attempt.response.body
            try:
                parsed = json.loads(data)
            except json.JSONDecodeError:
                parsed = None
            if isinstance(parsed, dict):
                await _remember(
                    str(parsed.get("id") or ""),
                    team,
                    provider,
                    requested,
                    model,
                    parsed.get("usage"),
                )
            return attempt.response
        if attempt.kind == "stream":
            return _stream_response(attempt, team, provider, requested, model)
        if attempt.kind == "client" and attempt.response is not None:
            if probing:
                await release_probe(provider.name)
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
        if swapped:
            return None
        retries += 1
        if retries > MAX_RETRIES:
            return None
        remaining = deadline - time.monotonic()
        wait = retry_wait_s(retries, attempt.retry_after, remaining)
        if wait is None:
            return None
        await _sleep(wait)


@router.post("/v1/chat/completions", response_model=None)
async def chat_completions(request: Request) -> JSONResponse | StreamingResponse:
    team, auth_error = await authenticate(request.headers.get("authorization"))
    if auth_error == "missing_api_key":
        return error_response(401, "Missing API key", "invalid_request_error", "missing_api_key")
    if auth_error is not None or team is None:
        return error_response(401, "Invalid API key", "invalid_request_error", "invalid_api_key")

    try:
        body = await request.json()
    except Exception:
        return error_response(400, "Request body must be JSON", "invalid_request_error", "invalid_json")
    invalid = _validate(body)
    if invalid is not None:
        return invalid

    requested = str(body["model"])
    stream = bool(body.get("stream"))
    providers = load_providers()
    names = [provider.name for provider in providers]
    chaos = chaos_target(request.headers.get("x-tomato-chaos"), set(names))
    latency = await latency_p50(names)
    quality = await quality_ranks()
    order = pin_primary(order_providers(providers, team.policy, latency, quality), requested)
    timeout_s = max(provider.timeout_s for provider in providers) if providers else 60.0
    deadline = time.monotonic() + timeout_s * (MAX_RETRIES + 1) + DEADLINE_PAD_S
    saw_unconfigured = False
    saw_failure = False

    for provider in order:
        if provider.name == chaos:
            log.info("chaos skip provider=%s team=%s", provider.name, team.team_id)
            continue
        if not provider.api_key:
            saw_unconfigured = True
            continue
        decision = await begin_call(provider.name)
        if decision == "skip":
            log.info("breaker skip provider=%s team=%s", provider.name, team.team_id)
            saw_failure = True
            continue
        outcome = await _one_provider(
            body,
            team,
            provider,
            requested,
            team.policy,
            stream,
            deadline,
            probing=decision == "probe",
        )
        if outcome is not None:
            return outcome
        saw_failure = True

    if saw_unconfigured and not saw_failure:
        return error_response(503, "No provider is configured", "server_error", "provider_not_configured")
    return error_response(503, "All providers failed", "server_error", "providers_unavailable")
