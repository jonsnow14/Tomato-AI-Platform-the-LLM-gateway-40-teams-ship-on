"""OpenAI-compatible chat completions. The gateway does not run tools."""

from __future__ import annotations

import json
import logging
from collections.abc import AsyncIterator

import httpx
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse, StreamingResponse

from shared.auth import TeamKey, authenticate
from shared.errors import error_response
from shared.providers import Provider, resolve_target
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
    provider, outbound = resolve_target(requested, team.policy)
    if not provider.api_key:
        return error_response(
            503,
            f"Provider {provider.name} is not configured",
            "server_error",
            "provider_not_configured",
        )

    payload = _outbound_body(body, outbound, stream)
    url = f"{provider.base_url}/chat/completions"
    headers = {"Authorization": f"Bearer {provider.api_key}", "Content-Type": "application/json"}
    timeout = httpx.Timeout(provider.timeout_s, connect=5.0)
    log.info(
        "completion team=%s provider=%s requested=%s outbound=%s stream=%s",
        team.team_id,
        provider.name,
        requested,
        outbound,
        stream,
    )

    if stream:
        return await _stream(url, headers, payload, timeout, team, provider, requested, outbound)
    return await _complete(url, headers, payload, timeout, team, provider, requested, outbound)


async def _complete(
    url: str,
    headers: dict[str, str],
    payload: dict[str, object],
    timeout: httpx.Timeout,
    team: TeamKey,
    provider: Provider,
    requested: str,
    outbound: str,
) -> JSONResponse:
    try:
        async with httpx.AsyncClient(timeout=timeout, trust_env=False) as client:
            response = await client.post(url, headers=headers, json=payload)
    except httpx.TimeoutException:
        return error_response(504, "Provider timed out", "server_error", "provider_timeout")
    except httpx.HTTPError:
        return error_response(502, "Provider request failed", "server_error", "provider_error")

    try:
        data = response.json()
    except Exception:
        return error_response(502, "Provider returned a non-JSON body", "server_error", "provider_error")
    if not isinstance(data, dict):
        return error_response(502, "Provider returned an unexpected body", "server_error", "provider_error")
    if response.status_code < 400:
        request_id = str(data.get("id") or "")
        await _remember(request_id, team, provider, requested, outbound, data.get("usage"))
    return JSONResponse(status_code=response.status_code, content=data)


async def _stream(
    url: str,
    headers: dict[str, str],
    payload: dict[str, object],
    timeout: httpx.Timeout,
    team: TeamKey,
    provider: Provider,
    requested: str,
    outbound: str,
) -> JSONResponse | StreamingResponse:
    client = httpx.AsyncClient(timeout=timeout, trust_env=False)
    try:
        response = await client.send(
            client.build_request("POST", url, headers=headers, json=payload),
            stream=True,
        )
    except httpx.TimeoutException:
        await client.aclose()
        return error_response(504, "Provider timed out", "server_error", "provider_timeout")
    except httpx.HTTPError:
        await client.aclose()
        return error_response(502, "Provider request failed", "server_error", "provider_error")

    if response.status_code >= 400:
        raw = await response.aread()
        await response.aclose()
        await client.aclose()
        try:
            data = json.loads(raw)
        except Exception:
            return error_response(
                response.status_code,
                "Provider request failed",
                "server_error",
                "provider_error",
            )
        if not isinstance(data, dict):
            return error_response(
                response.status_code,
                "Provider request failed",
                "server_error",
                "provider_error",
            )
        return JSONResponse(status_code=response.status_code, content=data)

    async def generate() -> AsyncIterator[bytes]:
        request_id = ""
        usage: object = None
        try:
            async for line in response.aiter_lines():
                if line.startswith("data:"):
                    piece = line[5:].strip()
                    if piece and piece != "[DONE]":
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
        finally:
            await _remember(request_id, team, provider, requested, outbound, usage)
            await response.aclose()
            await client.aclose()

    return StreamingResponse(
        generate(),
        media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )
