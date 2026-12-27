"""Read the traces stream and insert rows after the gateway has responded."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import uuid
from typing import Any

import psycopg
from psycopg.types.json import Json
from redis.asyncio import Redis
from redis.exceptions import ResponseError

from shared.cache import insert_cache_row
from shared.traces import GROUP, consumer_name, stream_name

log = logging.getLogger("trace-worker")

BATCH = 100


def _client() -> Redis:
    """Open a Redis client for one consume call.

    Used by: consume_available and the worker loop.
    Changing this: makes stream entries bytes, or talks to the wrong Redis. decode_responses
    stays on.
    Test: `uv run pytest tests/test_traces.py`.
    """
    return Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)


async def ensure_group(client: Redis) -> None:
    """Create the consumer group and the stream when either is missing.

    Used by: consume_available before the first read.
    Changing this: starts the group at the wrong id, so a restart skips events that were
    already added. BUSYGROUP means the group already exists.
    Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
    """
    try:
        await client.xgroup_create(stream_name(), GROUP, id="0", mkstream=True)
    except ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


def _pairs(messages: object) -> list[tuple[str, dict[str, str]]]:
    """Normalize Redis stream messages to (id, string fields).

    Used by: _from_read and _from_claim.
    Changing this: drops a delivered event before insert. A non-dict field map is skipped.
    Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
    """
    found: list[tuple[str, dict[str, str]]] = []
    if not isinstance(messages, list):
        return found
    for message in messages:
        if not isinstance(message, (list, tuple)) or len(message) < 2:
            continue
        fields = message[1]
        if not isinstance(fields, dict):
            continue
        found.append((str(message[0]), {str(key): str(value) for key, value in fields.items()}))
    return found


def _from_read(raw: object) -> list[tuple[str, dict[str, str]]]:
    """Pull messages out of an XREADGROUP reply.

    Used by: _read_batch for pending and new entries.
    Changing this: stops the worker from seeing events the gateway added.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    if not isinstance(raw, list):
        return []
    found: list[tuple[str, dict[str, str]]] = []
    for item in raw:
        if isinstance(item, (list, tuple)) and len(item) >= 2:
            found.extend(_pairs(item[1]))
    return found


def _from_claim(raw: object) -> list[tuple[str, dict[str, str]]]:
    """Pull messages out of an XAUTOCLAIM reply.

    Used by: _read_batch when another consumer left entries pending.
    Changing this: leaves a crashed worker's entries unclaimed. The reply's second item
    is the message list.
    Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
    """
    if not isinstance(raw, (list, tuple)) or len(raw) < 2:
        return []
    return _pairs(raw[1])


async def _read_batch(client: Redis, block_ms: int) -> list[tuple[str, dict[str, str]]]:
    """Read this consumer's pending entries, then claim idle ones, then read new ones.

    Used by: consume_available. Pending entries are the crash path: they were delivered
    and not acknowledged.
    Changing this: acknowledges nothing and also inserts nothing, or skips redelivery.
    Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
    """
    await ensure_group(client)
    name = stream_name()
    consumer = consumer_name()
    pending = _from_read(await client.xreadgroup(GROUP, consumer, {name: "0"}, count=BATCH))
    if pending:
        return pending
    idle = int(os.environ.get("TRACE_CLAIM_IDLE_MS", "60000") or "60000")
    claimed = _from_claim(
        await client.xautoclaim(name, GROUP, consumer, min_idle_time=max(0, idle), start_id="0-0", count=BATCH)
    )
    if claimed:
        return claimed
    fresh = _from_read(
        await client.xreadgroup(GROUP, consumer, {name: ">"}, count=BATCH, block=max(1, block_ms))
    )
    return fresh


def _uuid(value: object) -> str | None:
    """Return a canonical UUID string, or None when the value is not a UUID.

    Used by: _insert_one for request, team, and key ids.
    Changing this: accepts an id Postgres will reject, or drops a valid hex UUID.
    Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
    """
    try:
        return str(uuid.UUID(str(value)))
    except (TypeError, ValueError):
        return None


def _whole(value: object, default: int = 0) -> int:
    """Return an int, or the default when the value is not a number.

    Used by: _insert_one for token and latency fields.
    Changing this: stores a bad token count as zero or rejects a provider usage integer.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    try:
        return int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return default


def _insert_one(conn: psycopg.Connection[Any], event: dict[str, object]) -> bool:
    """Insert one trace row. A duplicate request id is a no-op. Return false when ids are not UUIDs.

    Used by: insert_events, inside a savepoint.
    Changing this: writes the wrong team or drops token totals. The conflict target is
    request_id.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    request_id = _uuid(event.get("request_id"))
    team_id = _uuid(event.get("team_id"))
    key_id = _uuid(event.get("key_id"))
    if request_id is None or team_id is None or key_id is None:
        return False
    status = event.get("status")
    if status not in {"success", "error"}:
        status = "error"
    source = event.get("usage_source")
    if source not in {"provider", "estimated", "none"}:
        source = "none"
    messages = event.get("messages")
    body = Json(messages) if isinstance(messages, list) else None
    conn.execute(
        """
        INSERT INTO traces (
            request_id, team_id, key_id, requested_model, outbound_model, policy,
            provider, fallback_from, prompt_tokens, completion_tokens, inr,
            usage_source, latency_ms, ttft_ms, cache_hit, pii_redactions,
            breaker_bypassed, status, error_type, messages
        )
        VALUES (
            %s, %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s, %s, %s
        )
        ON CONFLICT (request_id) DO NOTHING
        """,
        (
            request_id,
            team_id,
            key_id,
            str(event.get("requested_model") or ""),
            str(event.get("outbound_model") or ""),
            str(event.get("policy") or ""),
            str(event.get("provider") or ""),
            event.get("fallback_from") or None,
            max(0, _whole(event.get("prompt_tokens"))),
            max(0, _whole(event.get("completion_tokens"))),
            str(event.get("inr") or "0"),
            source,
            max(0, _whole(event.get("latency_ms"))),
            None if event.get("ttft_ms") is None else max(0, _whole(event.get("ttft_ms"))),
            bool(event.get("cache_hit")),
            max(0, _whole(event.get("pii_redactions"))),
            bool(event.get("breaker_bypassed")),
            status,
            None if event.get("error_type") is None else str(event.get("error_type")),
            body,
        ),
    )
    return True


def _insert_shadow(conn: psycopg.Connection[Any], event: dict[str, object]) -> bool:
    """Insert one shadow comparison. A duplicate request id is a no-op.

    Used by: insert_events when the event kind is shadow. The primary trace is a different row.
    Changing this: writes the shadow text into traces, or drops the length, latency, or rupee cost.
    The client response does not read this table.
    Test: `uv run pytest tests/test_shadow.py::test_shadow_copy_is_absent_from_the_client_body`.
    """
    request_id = _uuid(event.get("request_id"))
    team_id = _uuid(event.get("team_id"))
    model = event.get("shadow_model")
    provider = event.get("provider")
    if request_id is None or team_id is None or not isinstance(model, str) or not model:
        return False
    if not isinstance(provider, str) or not provider:
        return False
    conn.execute(
        """
        INSERT INTO shadow_comparisons (
            request_id, team_id, provider, shadow_model, output_length, latency_ms, inr
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (request_id) DO NOTHING
        """,
        (
            request_id,
            team_id,
            provider,
            model,
            max(0, _whole(event.get("output_length"))),
            max(0, _whole(event.get("latency_ms"))),
            str(event.get("inr") or "0"),
        ),
    )
    return True


def insert_events(batch: list[tuple[str, dict[str, str]]]) -> list[str]:
    """Insert a batch and return the stream ids to acknowledge.

    Used by: consume_available, in a worker thread. A database outage raises and acknowledges
    nothing. A bad row is acknowledged so it does not block the stream.
    Changing this: acknowledges before the commit, so a crash loses the row, or retries a
    poison event forever. A cache insert error stays in its own savepoint so the trace still commits.
    Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    ack: list[str] = []
    rows: list[tuple[str, dict[str, object]]] = []
    for stream_id, fields in batch:
        raw = fields.get("event")
        try:
            loaded = json.loads(raw) if raw else None
        except json.JSONDecodeError:
            loaded = None
        if not isinstance(loaded, dict):
            ack.append(stream_id)
            continue
        rows.append((stream_id, loaded))
    if not rows:
        return ack
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5) as conn:
        with conn.transaction():
            for stream_id, event in rows:
                try:
                    with conn.transaction():
                        if event.get("kind") == "shadow":
                            if not _insert_shadow(conn, event):
                                log.warning("shadow row skipped")
                        elif not _insert_one(conn, event):
                            log.warning("trace row skipped (bad id)")
                        else:
                            try:
                                with conn.transaction():
                                    insert_cache_row(conn, event)
                            except psycopg.OperationalError:
                                raise
                            except psycopg.Error as exc:
                                log.warning("cache row skipped (%s)", exc.__class__.__name__)
                except psycopg.OperationalError:
                    raise
                except psycopg.Error as exc:
                    log.warning("trace row skipped (%s)", exc.__class__.__name__)
                ack.append(stream_id)
    return ack


async def consume_available(block_ms: int = 1) -> int:
    """Insert one batch of pending or new traces and acknowledge it. Return how many were acked.

    Used by: the worker loop and tests/test_traces.py. The ack runs only after insert_events
    returns.
    Changing this: inserts on the gateway path, or acks a batch that did not commit.
    Test: `uv run pytest tests/test_traces.py`.
    """
    client = _client()
    try:
        batch = await _read_batch(client, block_ms)
        if not batch:
            return 0
        ack_ids = await asyncio.to_thread(insert_events, batch)
        if ack_ids:
            await client.xack(stream_name(), GROUP, *ack_ids)
            if os.environ.get("TOMATO_RENDER") == "1":
                await client.xdel(stream_name(), *ack_ids)
        return len(ack_ids)
    finally:
        await client.aclose()


async def run_forever() -> None:
    """Consume traces until SIGINT or SIGTERM.

    Used by: worker.__main__.main after migrations.
    Changing this: makes the worker exit while Compose expects it to stay up, or makes it
    ignore a stop signal.
    Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _stop() -> None:
        """Mark the worker loop to finish after the current read.

        Used by: the SIGINT and SIGTERM handlers in run_forever.
        Changing this: leaves the worker running after docker stop.
        Test: `uv run pytest tests/test_traces.py::test_a_failed_insert_is_redelivered`.
        """
        log.info("trace worker stopping")
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _stop)
    log.info("trace worker consuming %s", stream_name())
    while not stop.is_set():
        try:
            count = await consume_available(block_ms=1000)
        except Exception as exc:
            log.warning("trace consume failed (%s)", exc.__class__.__name__)
            await asyncio.sleep(1)
            continue
        if count:
            log.info("trace worker inserted %s", count)
