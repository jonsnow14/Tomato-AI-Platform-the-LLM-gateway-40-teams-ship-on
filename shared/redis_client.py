"""One Redis client per event loop for auth, RPM, and budget commands.

A fresh TCP handshake on every command dominates 50 concurrent tool streams.
Callers keep this client open and send the next command on it.
"""

from __future__ import annotations

import asyncio
import os

from redis.asyncio import Redis
from redis.commands.core import AsyncScript

_loop_clients: dict[tuple[int, str], Redis] = {}


def command_client() -> Redis:
    """Return the Redis client for this event loop, opening it on first use.

    Used by: shared.auth, shared.budgets, and shared.breaker. One loop keeps one pool.
    Changing this: opens a connection per auth, RPM, or budget command. The 50-stream
    overhead measurement then spends its time on handshakes. A client is not shared
    across event loops. Callers must not close it after one command.
    Test: `uv run python -m scripts.load_overhead`.
    """
    url = os.environ["REDIS_URL"]
    key = (id(asyncio.get_running_loop()), url)
    client = _loop_clients.get(key)
    if client is not None:
        return client
    client = Redis.from_url(
        url,
        decode_responses=True,
        socket_connect_timeout=2,
        max_connections=256,
    )
    _loop_clients[key] = client
    return client


_scripts: dict[tuple[int, str], AsyncScript] = {}


def cached_script(source: str) -> AsyncScript:
    """Return a registered AsyncScript (EVALSHA) bound to the loop's command_client."""
    client = command_client()
    key = (id(client), source)
    fn = _scripts.get(key)
    if fn is None:
        fn = client.register_script(source)
        _scripts[key] = fn
    return fn
