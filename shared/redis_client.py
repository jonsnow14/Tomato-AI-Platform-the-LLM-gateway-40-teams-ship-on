"""One Redis client per event loop for auth, RPM, and budget commands.

A fresh TCP handshake on every command dominates 50 concurrent tool streams.
Callers keep this client open and send the next command on it.
"""

from __future__ import annotations

import asyncio
import os

from redis.asyncio import Redis

_loop_clients: dict[int, Redis] = {}


def command_client() -> Redis:
    """Return the Redis client for this event loop, opening it on first use.

    Used by: shared.auth, shared.budgets, and shared.breaker. One loop keeps one pool.
    Changing this: opens a connection per auth, RPM, or budget command. The 50-stream
    overhead measurement then spends its time on handshakes. A client is not shared
    across event loops. Callers must not close it after one command.
    Test: `uv run python -m scripts.load_overhead`.
    """
    loop_id = id(asyncio.get_running_loop())
    client = _loop_clients.get(loop_id)
    if client is not None:
        return client
    client = Redis.from_url(
        os.environ["REDIS_URL"],
        decode_responses=True,
        socket_connect_timeout=2,
        max_connections=64,
    )
    _loop_clients[loop_id] = client
    return client
