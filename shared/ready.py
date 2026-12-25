"""Readiness probes. Gateway checks Redis. Control checks Postgres."""

from __future__ import annotations

import asyncio
import os

import psycopg
from redis.asyncio import Redis


async def ping_redis() -> None:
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
    url = os.environ.get("DATABASE_URL", "")
    if not url:
        raise RuntimeError("DATABASE_URL is not set")

    def _ping() -> None:
        with psycopg.connect(url, connect_timeout=2) as conn:
            row = conn.execute("SELECT 1").fetchone()
        if row is None or row[0] != 1:
            raise RuntimeError("postgres probe failed")

    await asyncio.to_thread(_ping)
