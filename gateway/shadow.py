"""Shadow copy of a finished completion. The client never sees this response."""

from __future__ import annotations

import json
import logging
import time
from typing import Any

import httpx
from fastapi import BackgroundTasks
from fastapi.responses import JSONResponse, StreamingResponse

from shared.auth import TeamKey
from shared.providers import Provider, load_providers
from shared.redact import redact_messages
from shared.traces import enqueue_trace, inr_for

log = logging.getLogger("gateway.shadow")


def _provider_for(model_id: str) -> Provider | None:
    """Return the configured provider whose catalog lists model_id.

    Used by: run_shadow. An empty vendor key is skipped.
    Changing this: sends the shadow call to a provider that does not list the model, or
    skips a provider that does. The first catalog match wins.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    for provider in load_providers():
        if provider.api_key and model_id in provider.model_ids():
            return provider
    return None


def _assistant_text(payload: dict[str, Any]) -> str:
    """Join assistant content strings from a non-streaming completion.

    Used by: run_shadow, for the stored output length.
    Changing this: stores a length that ignores the text the shadow model returned.
    Tool-call argument strings are not included. The client does not receive this text.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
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
            parts.append(message["content"])
    return "".join(parts)


def _usage(payload: dict[str, Any]) -> tuple[int, int]:
    """Return prompt and completion tokens from a completion, or zeros.

    Used by: run_shadow, before the rupee cost is computed.
    Changing this: bills the shadow row for tokens the provider did not report.
    A missing usage object is zero, not an estimate.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    usage = payload.get("usage")
    if not isinstance(usage, dict):
        return 0, 0
    try:
        return max(0, int(usage.get("prompt_tokens") or 0)), max(0, int(usage.get("completion_tokens") or 0))
    except (TypeError, ValueError):
        return 0, 0


def _payload(
    model: str,
    messages: list[object],
    tools: list[object] | None,
    temperature: object,
    max_tokens: object,
) -> dict[str, object]:
    """Build one non-streaming shadow body. Message text is redacted again.

    Used by: run_shadow. stream is always false so the copy is one JSON object.
    Changing this: streams the shadow call or forwards the client's stream flag.
    The vendor body must not contain a raw phone, email, Aadhaar, or PAN.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    redact_messages(messages)
    body: dict[str, object] = {"model": model, "messages": messages, "stream": False}
    if tools:
        body["tools"] = tools
    if temperature is not None:
        body["temperature"] = temperature
    if max_tokens is not None:
        body["max_tokens"] = max_tokens
    return body


async def _post(provider: Provider, payload: dict[str, object]) -> tuple[int, dict[str, Any] | None, int]:
    """POST one shadow completion. Return status, JSON object, and latency in milliseconds.

    Used by: run_shadow. The call does not touch the breaker or the team budget.
    Changing this: charges the caller for the copy, or lets a slow shadow hold the client open.
    trust_env is false. The timeout is the provider timeout, capped at 20 seconds.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    budget = min(20.0, max(0.05, provider.timeout_s))
    timeout = httpx.Timeout(budget, connect=min(5.0, budget))
    headers = {"Authorization": f"Bearer {provider.api_key}", "Content-Type": "application/json"}
    url = f"{provider.base_url}/chat/completions"
    started = time.monotonic()
    try:
        async with httpx.AsyncClient(timeout=timeout, trust_env=False) as client:
            response = await client.post(url, headers=headers, json=payload)
            raw = response.content
            status = response.status_code
    except httpx.HTTPError:
        status = 0
        raw = b""
    latency_ms = max(0, int((time.monotonic() - started) * 1000))
    try:
        loaded = json.loads(raw) if raw else None
    except json.JSONDecodeError:
        loaded = None
    if not isinstance(loaded, dict):
        loaded = None
    return status, loaded, latency_ms


async def run_shadow(
    team_id: str,
    request_id: str,
    policy: str,
    shadow_model: str,
    messages: list[object],
    tools: list[object] | None,
    temperature: object,
    max_tokens: object,
) -> None:
    """Call the provider that lists shadow_model and enqueue the comparison.

    Used by: schedule_shadow, after the client response has been closed.
    Changing this: puts the shadow body on the client response, or runs the copy before
    that response is finished. A missing catalog id does not call a vendor. One 400
    retries that provider's policy default when it differs.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    provider = _provider_for(shadow_model)
    if provider is None:
        return
    model = shadow_model
    status, loaded, latency_ms = await _post(
        provider,
        _payload(model, messages, tools, temperature, max_tokens),
    )
    if status == 400:
        default = provider.default_model(policy)
        if default != model:
            model = default
            status, loaded, retry_ms = await _post(
                provider,
                _payload(model, messages, tools, temperature, max_tokens),
            )
            latency_ms += retry_ms
    text = _assistant_text(loaded) if isinstance(loaded, dict) and status < 400 else ""
    prompt_tokens, completion_tokens = _usage(loaded) if isinstance(loaded, dict) else (0, 0)
    try:
        cost = inr_for(provider, model, prompt_tokens, completion_tokens)
    except Exception:
        cost = "0"
    try:
        await enqueue_trace(
            {
                "kind": "shadow",
                "request_id": request_id,
                "team_id": team_id,
                "provider": provider.name,
                "shadow_model": model,
                "output_length": len(text),
                "latency_ms": latency_ms,
                "inr": cost,
            }
        )
    except Exception as exc:
        log.warning("shadow enqueue failed (%s)", exc.__class__.__name__)


def schedule_shadow(
    background: BackgroundTasks,
    team: TeamKey,
    body: dict[str, object],
    request_id: str,
    response: JSONResponse | StreamingResponse,
) -> None:
    """Queue a shadow copy when the team has a shadow model and the client response is success.

    Used by: gateway.chat.chat_completions on a cache hit and on a provider response.
    Changing this: runs the copy before the response is returned, or shadows a 4xx.
    The queued task uses copies of the messages and tools. The client body is unchanged.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    from shared.providers import judge_mode

    if judge_mode.get():
        return
    model = team.shadow_model.strip()
    if not model or response.status_code >= 400:
        return
    messages = body.get("messages")
    copied_messages = json.loads(json.dumps(messages)) if isinstance(messages, list) else []
    tools = body.get("tools")
    copied_tools = json.loads(json.dumps(tools)) if isinstance(tools, list) else None
    background.add_task(
        run_shadow,
        team.team_id,
        request_id,
        team.policy,
        model,
        copied_messages,
        copied_tools,
        body.get("temperature"),
        body.get("max_tokens"),
    )
