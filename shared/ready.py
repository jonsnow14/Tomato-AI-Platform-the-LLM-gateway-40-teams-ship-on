"""Readiness probes. Gateway checks Redis. Control checks Postgres."""

from __future__ import annotations

import asyncio
import os

import psycopg
from redis.asyncio import Redis


async def ping_redis() -> None:
    """PING the Redis URL in REDIS_URL and raise if the variable is missing or the reply is
    not a PONG.

    Used by: gateway.app._probe, which health_app mounts on the gateway's GET /readyz.
    Changing this: makes the gateway look ready when Redis is down, or look down when Redis is healthy.
    The socket timeouts are 2 seconds.
    Test: `uv run pytest tests/test_health.py::test_gateway_readyz_fails_without_redis tests/test_health.py::test_gateway_readyz_ok`.
    """
    url = os.environ.get("REDIS_URL", "")
    if not url:
        raise RuntimeError("REDIS_URL is not set")
    client = Redis.from_url(url, socket_connect_timeout=2, socket_timeout=2)
    try:
        pong = await client.ping()
    finally:
        await client.aclose()
    if pong not in (True, b"PONG", "PONG"):
        raise RuntimeError("redis ping failed")


async def ping_postgres() -> None:
    """Check DATABASE_URL by running SELECT 1 on a worker thread, and raise if the variable
    is missing or the row is not 1.

    Used by: control.app._probe and agent.app._probe, which health_app mounts on GET /readyz.
    Changing this: makes control /readyz lie about Postgres. The connect timeout is 2 seconds. The
    query runs off the event loop because psycopg's connect here is synchronous.
    Test: `uv run pytest tests/test_health.py::test_control_readyz_fails_without_postgres tests/test_health.py::test_control_readyz_ok`.
    """
    url = os.environ.get("DATABASE_URL", "")
    if not url:
        raise RuntimeError("DATABASE_URL is not set")

    def _ping() -> None:
        """Open DATABASE_URL, run SELECT 1, and raise unless the first column is 1.

        Used by: ping_postgres, through asyncio.to_thread. Nothing else calls it.
        Changing this: makes the control readiness probe accept a failed query or block the event loop if
        the call is no longer delegated to a thread.
        Test: `uv run pytest tests/test_health.py::test_control_readyz_fails_without_postgres tests/test_health.py::test_control_readyz_ok`.
        """
        with psycopg.connect(url, connect_timeout=2) as conn:
            row = conn.execute("SELECT 1").fetchone()
        if row is None or row[0] != 1:
            raise RuntimeError("postgres probe failed")

    await asyncio.to_thread(_ping)
