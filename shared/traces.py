"""Best-effort trace events on the Redis stream `traces`.

The gateway enqueues one JSON event after it has the outcome. The worker
inserts the row. A slow Redis does not hold the client past the budget.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal

from redis.asyncio import Redis

from shared.budgets import spec_for
from shared.providers import Provider
from shared.routing import rupees_per_1k, usd_inr

log = logging.getLogger("gateway.trace")

STREAM = "traces"
GROUP = "trace-worker"
MAXLEN = 100_000
BUDGET_S = 0.005
DROPPED_KEY = "trace_enqueue_dropped"


@dataclass
class TraceDraft:
    """One request's trace, filled as the gateway learns the provider outcome.

    Used by: gateway.chat, which creates it after auth and passes it through the provider
    loop. emit_trace sends it to Redis.
    Changing this: drops a field the worker inserts or the dashboard shows. request_id is the
    gateway id, not the provider completion id. cache_store is the optional cache row. cache_plan
    stays off the stream.
    Test: `uv run pytest tests/test_traces.py tests/test_cache.py`.
    """

    request_id: str
    team_id: str
    key_id: str
    requested_model: str
    policy: str
    started: float
    messages: list[object] | None = None
    outbound_model: str = ""
    provider: str = ""
    fallback_from: str | None = None
    prompt_tokens: int = 0
    completion_tokens: int = 0
    inr: str = "0"
    usage_source: str = "none"
    latency_ms: int = 0
    ttft_ms: int | None = None
    cache_hit: bool = False
    pii_redactions: int = 0
    breaker_bypassed: bool = False
    status: str = "error"
    error_type: str | None = None
    emitted: bool = False
    cache_store: dict[str, object] | None = None
    cache_plan: object | None = None

    def event(self) -> dict[str, object]:
        """Return the JSON object stored in the stream. Omit messages when the body is off.

        Used by: emit_trace. The worker reads the same keys.
        Changing this: makes the worker skip the row or store a different team. The API key is
        not a field.
        Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
        """
        payload: dict[str, object] = {
            "request_id": self.request_id,
            "team_id": self.team_id,
            "key_id": self.key_id,
            "requested_model": self.requested_model,
            "outbound_model": self.outbound_model,
            "policy": self.policy,
            "provider": self.provider,
            "fallback_from": self.fallback_from,
            "prompt_tokens": self.prompt_tokens,
            "completion_tokens": self.completion_tokens,
            "inr": self.inr,
            "usage_source": self.usage_source,
            "latency_ms": self.latency_ms,
            "ttft_ms": self.ttft_ms,
            "cache_hit": self.cache_hit,
            "pii_redactions": self.pii_redactions,
            "breaker_bypassed": self.breaker_bypassed,
            "status": self.status,
            "error_type": self.error_type,
        }
        if self.messages is not None:
            payload["messages"] = self.messages
        if self.cache_store is not None:
            payload["cache_store"] = self.cache_store
        return payload


def stream_name() -> str:
    """Return the Redis stream name. TRACE_STREAM overrides `traces` for an isolated test.

    Used by: enqueue_trace and the trace worker.
    Changing this: splits writers from readers. Production stays on `traces` when the env is unset.
    Test: `uv run pytest tests/test_traces.py`.
    """
    name = os.environ.get("TRACE_STREAM", "").strip()
    return name or STREAM


def consumer_name() -> str:
    """Return the Redis consumer name. TRACE_CONSUMER overrides the stable `trace-worker` name.

    Used by: the trace worker when it reads the group.
    Changing this: leaves pending entries on the old consumer until the claim idle time passes.
    Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
    """
    name = os.environ.get("TRACE_CONSUMER", "").strip()
    return name or "trace-worker"


def new_trace(team_id: str, key_id: str, policy: str, started: float) -> TraceDraft:
    """Start a draft with a new request id and no provider outcome yet.

    Used by: gateway.chat.chat_completions after the key is accepted.
    Changing this: reuses an id or starts the latency clock at the wrong time. The id is a UUID.
    Test: `uv run pytest tests/test_traces.py`.
    """
    return TraceDraft(
        request_id=str(uuid.uuid4()),
        team_id=team_id,
        key_id=key_id,
        requested_model="",
        policy=policy,
        started=started,
    )


def take_messages(draft: TraceDraft, body: object) -> None:
    """Copy request messages onto the draft unless TRACE_MESSAGES is off.

    Used by: gateway.chat._record_messages after redaction, so the stored text is the redacted form.
    Changing this: stores message text when the switch is off, or drops the demo body. The
    bearer key is not part of the body copied here. Raw PII must already be gone.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    flag = os.environ.get("TRACE_MESSAGES", "1").strip().lower()
    if flag in {"0", "false", "no", "off"}:
        draft.messages = None
        return
    messages = body.get("messages") if isinstance(body, dict) else None
    draft.messages = messages if isinstance(messages, list) else None


def inr_for(provider: Provider, model_id: str, prompt_tokens: int, completion_tokens: int) -> str:
    """Return the rupee cost of the token counts at the answering model's price.

    Used by: gateway.chat after a settled call. The figure is tokens times rupees per 1K,
    divided by 1000. It is not the ceiled milli-rupee hold.
    Changing this: changes spend on the dashboard. A missing model uses the provider's first row.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    spec = spec_for(provider, model_id)
    rate = usd_inr()
    cost = Decimal(prompt_tokens) * rupees_per_1k(spec.input_per_1m, spec.currency, rate)
    cost += Decimal(completion_tokens) * rupees_per_1k(spec.output_per_1m, spec.currency, rate)
    rupees = cost / Decimal(1000)
    return format(rupees.quantize(Decimal("0.000000001")), "f")


_loop_clients: dict[int, Redis] = {}


def _client() -> Redis:
    """Return the Redis client for this event loop, opening it on first use.

    Used by: _xadd and _incr_dropped. One loop keeps one client so a later XADD does not
    pay for a new TCP handshake inside the 5 ms budget. A client is never shared across loops.
    Changing this: opens a client on the wrong loop, or closes it after every command so a
    cache-sized event misses the budget.
    Test: `uv run pytest tests/test_traces.py tests/test_judge.py::test_cache_isolation_exact_hit_order_miss_and_redacted_miss`.
    """
    loop_id = id(asyncio.get_running_loop())
    client = _loop_clients.get(loop_id)
    if client is not None:
        return client
    client = Redis.from_url(
        os.environ["REDIS_URL"],
        decode_responses=True,
        socket_connect_timeout=1,
        socket_timeout=1,
    )
    _loop_clients[loop_id] = client
    return client


def _forget_client() -> Redis | None:
    """Drop the Redis client for this loop so the next command reconnects.

    Used by: enqueue_trace after a cancelled or failed XADD. The cancelled command can leave
    the shared client unusable.
    Changing this: reuses a client that was cancelled mid-command, so later traces fail.
    Test: `uv run pytest tests/test_traces.py::test_a_slow_redis_does_not_hold_the_completion`.
    """
    return _loop_clients.pop(id(asyncio.get_running_loop()), None)


async def _xadd(encoded: str) -> None:
    """Append one encoded event to the trace stream with MAXLEN ~ 100000.

    Used by: enqueue_trace, inside the time budget. The JSON is already encoded.
    Changing this: writes a different stream or drops the length cap. The field name is event.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    maxlen = int(os.environ.get("TOMATO_TRACE_MAXLEN", str(MAXLEN)))
    await _client().xadd(
        stream_name(),
        {"event": encoded},
        maxlen=maxlen,
        approximate=True,
    )


async def _incr_dropped() -> None:
    """Increment trace_enqueue_dropped. The key has no TTL.

    Used by: enqueue_trace when XADD misses its budget.
    Changing this: hides dropped traces. The completion still returns.
    Test: `uv run pytest tests/test_traces.py::test_a_slow_redis_does_not_hold_the_completion`.
    """
    await _client().incr(DROPPED_KEY)


async def enqueue_trace(payload: dict[str, object]) -> None:
    """XADD the event. On a miss of the 5 ms budget, count a drop and return.

    Used by: emit_trace. The caller has already built the redacted event. JSON encoding
    happens before the budget, so the 5 ms covers the Redis command.
    Changing this: waits on Redis for the whole insert path, or drops a trace without counting it.
    The payload is not logged.
    Test: `uv run pytest tests/test_traces.py::test_a_slow_redis_does_not_hold_the_completion tests/test_judge.py::test_cache_isolation_exact_hit_order_miss_and_redacted_miss`.
    """
    try:
        encoded = json.dumps(payload, separators=(",", ":"))
    except (TypeError, ValueError):
        log.warning("trace enqueue dropped team=%s error=TypeError", payload.get("team_id"))
        encoded = ""
    if not encoded:
        try:
            await asyncio.wait_for(_incr_dropped(), timeout=0.05)
        except Exception:
            log.warning("trace drop counter failed")
        return
    try:
        configured = os.environ.get("TOMATO_TRACE_TIMEOUT_MS", "").strip()
        timeout = float(configured) / 1000 if configured else BUDGET_S
        await asyncio.wait_for(_xadd(encoded), timeout=timeout)
        from shared.wakeup import notify

        notify("traces")
    except Exception as exc:
        from shared.wakeup import notify

        notify("traces")
        log.warning(
            "trace enqueue dropped team=%s error=%s",
            payload.get("team_id"),
            exc.__class__.__name__,
        )
        stale = _forget_client()
        if stale is not None:
            try:
                await asyncio.wait_for(stale.aclose(), timeout=0.05)
            except Exception:
                log.warning("trace client close failed")
        try:
            await asyncio.wait_for(_incr_dropped(), timeout=0.05)
        except Exception:
            log.warning("trace drop counter failed")


async def emit_trace(draft: TraceDraft) -> None:
    """Stamp latency and enqueue the draft once.

    Used by: gateway.chat on every finished authenticated request, including a stream's
    finally block.
    Changing this: writes two rows for one call, or skips the enqueue. A second call sees
    emitted and returns.
    Test: `uv run pytest tests/test_traces.py`.
    """
    if draft.emitted:
        return
    draft.emitted = True
    draft.latency_ms = max(0, int((time.monotonic() - draft.started) * 1000))
    await enqueue_trace(draft.event())
