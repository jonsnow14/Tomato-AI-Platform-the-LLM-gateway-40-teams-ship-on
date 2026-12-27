"""Measure tool-stream overhead and one cache-lookup percentile.

Overhead is client time-to-first-byte minus the mock's X-Mock-Handler-Ms.
The cache line is embed plus the team-scoped query. It has no 50 ms target.
"""

from __future__ import annotations

import asyncio
import json
import math
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit

import httpx
import psycopg
import uvicorn
from psycopg import sql
import redis
from redis.asyncio import Redis

from shared.auth import TeamKey
from shared.cache import resolve_cache
from shared.embed import embed_text
from shared.http_pool import HttpPool
from shared.keys import generate_key, hash_key
from shared.migrate import apply_migrations


def p95(values: list[float]) -> float:
    """Return the nearest-rank 95th percentile. An empty list is 0.

    Used by: main, for both published lines.
    Changing this: reports a lower sample than the 95th of a 50-run list.
    The rank is ceil(0.95 * n) - 1 in the sorted list.
    Test: `uv run pytest tests/test_load.py::test_p95_uses_the_nearest_rank`.
    """
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, math.ceil(0.95 * len(ordered)) - 1)
    return ordered[index]


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL.

    Used by: main, to create and drop the measurement database.
    Changing this: applies migrations to the caller's database.
    Test: `uv run python -m scripts.load_overhead`.
    """
    return str(psycopg.conninfo.make_conninfo(url, dbname=name))


@contextmanager
def _database(base: str) -> Iterator[str]:
    """Create a throwaway database and drop it afterwards.

    Used by: main.
    Changing this: leaves tomato_load_* databases behind, or measures against shared data.
    Test: `uv run python -m scripts.load_overhead`.
    """
    name = "tomato_load_" + uuid.uuid4().hex[:12]
    admin = _with_database(base, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    url = _with_database(base, name)
    try:
        apply_migrations(url)
        yield url
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name)))


def _insert_key(database_url: str) -> str:
    """Insert a high-budget team and return the plaintext key.

    Used by: main, before the 50 streams. The key is not printed.
    Changing this: lets RPM reject the concurrent streams, or prints the key.
    rpm is 100000 and the cap is large. budget_refill is false.
    Test: `uv run python -m scripts.load_overhead`.
    """
    team_id = str(uuid.uuid4())
    key_id = str(uuid.uuid4())
    plaintext = generate_key()
    with psycopg.connect(database_url, connect_timeout=3) as conn:
        with conn.transaction():
            conn.execute(
                """
                INSERT INTO teams (id, name, rpm, budget_inr, budget_tokens, policy)
                VALUES (%s, %s, %s, %s, %s, 'best_quality')
                """,
                (team_id, "load", 100_000, "1000000", 100_000_000),
            )
            conn.execute(
                """
                INSERT INTO api_keys (id, team_id, key_hash, rpm)
                VALUES (%s, %s, %s, %s)
                """,
                (key_id, team_id, hash_key(plaintext), 100_000),
            )
    return plaintext


def _measurement_client() -> httpx.AsyncClient:
    """Return the client that times the 50 streams. Nagle is off and the pool holds 50.

    Used by: _streams. trust_env is false so a proxy is not added to localhost.
    Changing this: times a fresh TCP handshake on every sample, or delays small responses.
    The keepalive window is long enough for the warmup and the measured burst.
    Test: `uv run python -m scripts.load_overhead`.
    """
    return httpx.AsyncClient(
        timeout=30,
        trust_env=False,
        transport=httpx.AsyncHTTPTransport(
            trust_env=False,
            limits=httpx.Limits(
                max_connections=100,
                max_keepalive_connections=100,
                keepalive_expiry=30.0,
            ),
            socket_options=[(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)],
        ),
    )


def _check_stream(response: httpx.Response, data: bytes) -> None:
    """Fail the measurement unless the response is a complete successful mock stream.

    Used by: _streams for warmup and measured requests.
    Changing this: lets failed requests be published as latency samples.
    Test: `uv run pytest tests/test_load.py`.
    """
    if response.status_code != 200:
        raise RuntimeError(f"gateway returned HTTP {response.status_code}")
    if b'"pong"' not in data or b"data: [DONE]" not in data or b'"error"' in data:
        raise RuntimeError("gateway returned an incomplete or failed stream")


async def _streams(origin: str, key: str) -> list[float]:
    """Run 50 concurrent tool streams and return overhead milliseconds.

    Used by: main. Each request carries a dummy tool so the gateway skips the cache.
    Changing this: measures a cache lookup, or subtracts something other than the mock header.
    Overhead is client time to first body byte minus X-Mock-Handler-Ms.
    Fifty drained calls warm the pools first and are not samples.
    Test: `uv run python -m scripts.load_overhead`.
    """
    body = {
        "model": "grok-4.7",
        "stream": True,
        "tools": [{"type": "function", "function": {"name": "noop", "parameters": {"type": "object"}}}],
        "messages": [{"role": "user", "content": "ping"}],
    }
    headers = {"Authorization": f"Bearer {key}", "Content-Type": "application/json"}
    url = origin + "/v1/chat/completions"
    pool = HttpPool()

    async def drain() -> None:
        response = await pool.post_json(url, headers, body, 30.0)
        try:
            data = await response.aread()
        finally:
            await response.aclose()
        if response.status_code != 200:
            raise RuntimeError(f"gateway returned HTTP {response.status_code}")
        if b'"pong"' not in data or b"data: [DONE]" not in data or b'"error"' in data:
            raise RuntimeError("gateway returned an incomplete or failed stream")

    async def one() -> float:
        started = time.perf_counter()
        response = await pool.post_json(url, headers, body, 30.0)
        chunks: list[bytes] = []
        elapsed_ms = 0.0
        try:
            async for piece in response._iter_bytes():
                if piece and not chunks:
                    elapsed_ms = (time.perf_counter() - started) * 1000
                chunks.append(piece)
        finally:
            await response.aclose()
        data = b"".join(chunks)
        if response.status_code != 200:
            raise RuntimeError(f"gateway returned HTTP {response.status_code}")
        if b'"pong"' not in data or b"data: [DONE]" not in data or b'"error"' in data:
            raise RuntimeError("gateway returned an incomplete or failed stream")
        header = response.headers.get("x-mock-handler-ms")
        if header is None:
            raise RuntimeError("gateway did not forward X-Mock-Handler-Ms")
        return elapsed_ms - float(header)

    await asyncio.gather(*[drain() for _ in range(50)])
    return list(await asyncio.gather(*[one() for _ in range(50)]))


def _fastembed_cached() -> bool:
    """Return whether a local FastEmbed cache already contains an onnx file.

    Used by: _embed_mode. A missing cache must not start a download during the measurement.
    Changing this: treats a hash vector as FastEmbed, or skips a cache that is already on disk.
    The image path /opt/fastembed counts. The Chroma onnx tree does not.
    Test: `uv run python -m scripts.load_overhead`.
    """
    roots: list[Path] = []
    configured = os.environ.get("FASTEMBED_CACHE_PATH", "").strip()
    if configured:
        roots.append(Path(configured))
    roots.append(Path.home() / ".cache" / "fastembed")
    roots.append(Path(tempfile.gettempdir()) / "fastembed_cache")
    roots.append(Path("/opt/fastembed"))
    for root in roots:
        if not root.is_dir():
            continue
        if any(root.rglob("*.onnx")):
            return True
    return False


def _embed_mode() -> str:
    """Use FastEmbed when its weights are already local. Otherwise use hash.

    Used by: _cache_samples, before the timed lookups.
    Changing this: labels a hash timing as FastEmbed, or downloads weights inside the percentile.
    The probe call is not one of the 50 samples.
    Test: `uv run python -m scripts.load_overhead`.
    """
    if not _fastembed_cached():
        os.environ["CACHE_EMBED"] = "hash"
        return "hash"
    os.environ["CACHE_EMBED"] = "fastembed"
    if embed_text("warmup warehouse question") is None:
        os.environ["CACHE_EMBED"] = "hash"
        return "hash"
    return "fastembed"


def _delete_stream(name: str) -> None:
    """Delete the private measurement stream.

    Used by: main, after the samples, so a live worker never reads those events.
    Changing this: leaves traces-load-* streams in Redis.
    Test: `uv run python -m scripts.load_overhead`.
    """

    async def delete() -> None:
        """Delete one stream key and close the client.

        Used by: _delete_stream.
        Changing this: deletes a different Redis key.
        Test: `uv run python -m scripts.load_overhead`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)
        try:
            await client.delete(name)
        finally:
            await client.aclose()

    asyncio.run(delete())


def _cache_samples(team_id: str) -> tuple[str, list[float]]:
    """Time 50 cache-eligible lookups. Return the embedder name and the milliseconds.

    Used by: main. The first resolve warms the embedder and is not a sample.
    Changing this: includes model-load time in the percentile, or times a tool request
    that skips the lookup. There is no 50 ms target on this line. hash is not FastEmbed.
    Test: `uv run python -m scripts.load_overhead`.
    """
    mode = _embed_mode()
    team = TeamKey(
        team_id=team_id,
        key_id=str(uuid.uuid4()),
        rpm=100_000,
        policy="best_quality",
        blocked_topics=(),
        budget_inr="1000000",
        budget_tokens=100_000_000,
    )
    warmup = {"model": "auto", "messages": [{"role": "user", "content": "warmup warehouse question"}]}
    resolve_cache(warmup, team, "auto")
    samples: list[float] = []
    for index in range(50):
        body = {"model": "auto", "messages": [{"role": "user", "content": f"where is aisle {index}"}]}
        started = time.perf_counter()
        resolve_cache(body, team, "auto")
        samples.append((time.perf_counter() - started) * 1000)
    return mode, samples


def _start_mock() -> tuple[subprocess.Popen[bytes], str]:
    """Start the mock in its own process and return the process and its /v1 URL.

    Used by: main. A thread in this process loses the GIL to the gateway event loop, so the
    accept loop falls behind the 50 streams.
    Changing this: runs the mock in-process and counts that stall as gateway overhead.
    The port is chosen by the kernel. The process is not a Compose service.
    Test: `uv run python -m scripts.load_overhead`.
    """
    probe = socket.socket()
    probe.bind(("127.0.0.1", 0))
    port = int(probe.getsockname()[1])
    probe.close()
    env = os.environ.copy()
    env["MOCK_PORT"] = str(port)
    env["MOCK_HOST"] = "127.0.0.1"
    proc = subprocess.Popen(
        [sys.executable, "-m", "scripts.load_mock"],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError("mock exited before listening")
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return proc, f"http://127.0.0.1:{port}/v1"
        except OSError:
            time.sleep(0.05)
    proc.kill()
    raise RuntimeError("mock did not listen")



def _isolated_url(base: str, database: int) -> str:
    """Return a Redis URL for another logical database on the same server.

    Used by: _isolated_redis.
    Changing this: points the load test at the caller's Redis database.
    Test: `uv run pytest tests/test_load.py`.
    """
    parts = urlsplit(base)
    if parts.scheme not in {"redis", "rediss"}:
        raise RuntimeError("REDIS_URL must use redis:// or rediss://")
    query = [(k, v) for k, v in parse_qsl(parts.query, keep_blank_values=True) if k != "db"]
    return urlunsplit((parts.scheme, parts.netloc, f"/{database}", urlencode(query), parts.fragment))


@contextmanager
def _isolated_redis() -> Iterator[None]:
    """Give the measurement its own Redis state and remove only that state afterwards.

    Used by: main. A local redis-server is preferred; otherwise an empty logical database
    is claimed atomically.
    Changing this: deletes or changes routing state used by other gateway processes.
    Test: `uv run python -m scripts.load_overhead`.
    """
    original = os.environ["REDIS_URL"]
    binary = shutil.which("redis-server")
    proc: subprocess.Popen[bytes] | None = None
    selected: str | None = None
    marker = "tomato-load-owner"
    owner = uuid.uuid4().hex
    try:
        if binary:
            with socket.socket() as probe:
                probe.bind(("127.0.0.1", 0))
                port = int(probe.getsockname()[1])
            proc = subprocess.Popen(
                [binary, "--bind", "127.0.0.1", "--port", str(port), "--save", "",
                 "--appendonly", "no"],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            candidate = f"redis://127.0.0.1:{port}/0"
            deadline = time.monotonic() + 5
            with redis.Redis.from_url(candidate, socket_connect_timeout=0.2, socket_timeout=0.2) as client:
                while True:
                    if proc.poll() is not None:
                        raise RuntimeError("private Redis exited before listening")
                    try:
                        client.ping()
                        break
                    except redis.RedisError:
                        if time.monotonic() >= deadline:
                            raise RuntimeError("private Redis did not start")
                        time.sleep(0.05)
            os.environ["REDIS_URL"] = candidate
        else:
            with redis.Redis.from_url(original, socket_connect_timeout=2) as client:
                current = int(client.connection_pool.connection_kwargs.get("db", 0))
            for database in range(15, 0, -1):
                if database == current:
                    continue
                candidate = _isolated_url(original, database)
                try:
                    with redis.Redis.from_url(candidate, socket_connect_timeout=2) as client:
                        claimed = client.eval(
                            "if redis.call('DBSIZE') == 0 then "
                            "redis.call('SET', KEYS[1], ARGV[1]); return 1 end return 0",
                            1,
                            marker,
                            owner,
                        )
                except redis.exceptions.ResponseError:
                    continue
                if claimed:
                    selected = candidate
                    break
            if selected is None:
                raise RuntimeError("no empty Redis database is available for the load test")
            os.environ["REDIS_URL"] = selected
        yield
    finally:
        os.environ["REDIS_URL"] = original
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        if selected is not None:
            with redis.Redis.from_url(selected, decode_responses=True, socket_connect_timeout=2) as client:
                if client.get(marker) == owner:
                    keys = [key for key in client.scan_iter(count=1000) if key != marker]
                    for offset in range(0, len(keys), 1000):
                        client.delete(*keys[offset : offset + 1000])
                    client.delete(marker)


def _run_streams(origin: str, key: str) -> list[float]:
    """Run the measurement client in a separate process so it does not share the gateway GIL.

    Used by: main. The temporary team key is passed through stdin and is not printed.
    Changing this: adds client CPU contention to the measured gateway overhead.
    Test: `uv run python -m scripts.load_overhead`.
    """
    completed = subprocess.run(
        [sys.executable, "-m", "scripts.load_overhead", "--client", origin],
        input=key + "\n",
        text=True,
        capture_output=True,
        timeout=120,
        check=False,
    )
    if completed.returncode != 0:
        raise RuntimeError("load-test client failed:\n" + completed.stderr)
    return [float(value) for value in json.loads(completed.stdout)]


def _main() -> None:
    """Print the two load-test lines and exit.

    Used by: `uv run python -m scripts.load_overhead`.
    Changing this: prints a number from a different measurement than the README command.
    DATABASE_URL and REDIS_URL must already point at a reachable Postgres and Redis.
    The script points every vendor at a local mock and restores the environment.
    Test: `uv run python -m scripts.load_overhead`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        raise SystemExit("DATABASE_URL and REDIS_URL are required")
    extra = ("DATABASE_URL", "USD_INR", "PROVIDER_TIMEOUT_S", "CACHE_EMBED", "TRACE_STREAM", "TRACE_CONSUMER", "TOMATO_LOAD_TEST", "TOMATO_PHASE")
    saved = {
        key: os.environ.get(key)
        for key in list(os.environ)
        if key.endswith("_API_KEY") or key.endswith("_BASE_URL") or key in extra
    }
    for key in extra:
        saved.setdefault(key, os.environ.get(key))
    stream = "traces-load-" + uuid.uuid4().hex
    mock_proc, mock = _start_mock()
    config = uvicorn.Config("gateway.app:app", host="127.0.0.1", port=0, log_level="warning", access_log=False)
    http_server = uvicorn.Server(config)

    def run_http() -> None:
        """Run uvicorn until main sets should_exit.

        Used by: the measurement thread.
        Changing this: leaves the origin closed.
        Test: `uv run python -m scripts.load_overhead`.
        """
        http_server.run()

    http_thread = threading.Thread(target=run_http, daemon=True)
    try:
        with _database(base) as database_url:
            os.environ["DATABASE_URL"] = database_url
            os.environ["USD_INR"] = "84"
            os.environ["PROVIDER_TIMEOUT_S"] = "60"
            os.environ["CACHE_EMBED"] = "hash"
            os.environ["TOMATO_LOAD_TEST"] = "1"
            os.environ["TRACE_STREAM"] = stream
            os.environ["TRACE_CONSUMER"] = "load-" + uuid.uuid4().hex[:8]
            for name in ("XAI", "GROQ", "SARVAM", "OPENAI"):
                os.environ[f"{name}_API_KEY"] = ""
                os.environ[f"{name}_BASE_URL"] = mock
            os.environ["XAI_API_KEY"] = "vendor-xai"
            key = _insert_key(database_url)
            http_thread.start()
            deadline = time.monotonic() + 15
            while not http_server.started and time.monotonic() < deadline:
                time.sleep(0.05)
            if not http_server.started:
                raise RuntimeError("gateway did not start")
            sockets = http_server.servers[0].sockets
            if not sockets:
                raise RuntimeError("gateway has no socket")
            origin = f"http://127.0.0.1:{sockets[0].getsockname()[1]}"
            overhead = _run_streams(origin, key)
            ordered = sorted(overhead)
            print(
                f"min {ordered[0]:.2f} p50 {ordered[len(ordered) // 2]:.2f} max {ordered[-1]:.2f}"
            )
            mode, lookups = _cache_samples(str(uuid.uuid4()))
            print(f"tool_stream_overhead_p95_ms {p95(overhead):.2f}")
            print(f"cache_lookup_p95_ms {p95(lookups):.2f}")
            print(f"cache_embed {mode}")
            print(f"samples {len(overhead)}")
            with redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2) as rclient:
                enqueued = int(rclient.xlen(stream))
                dropped = int(rclient.get("trace_enqueue_dropped") or 0)
            print(f"traces_enqueued {enqueued}")
            print(f"traces_dropped {dropped}")
            from gateway.chat import PHASES

            buckets: dict[str, list[float]] = {}
            for label, value in PHASES:
                buckets.setdefault(label, []).append(value)
            for label, values in buckets.items():
                ordered_phase = sorted(values)
                mid = ordered_phase[len(ordered_phase) // 2]
                print(f"phase {label} n={len(values)} p50 {mid:.1f} max {ordered_phase[-1]:.1f}")
    finally:
        http_server.should_exit = True
        http_thread.join(timeout=5)
        mock_proc.terminate()
        try:
            mock_proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            mock_proc.kill()
        try:
            _delete_stream(stream)
        except Exception:
            pass
        for name, value in saved.items():
            if value is None:
                os.environ.pop(name, None)
            else:
                os.environ[name] = value


def main() -> None:
    """Run both measurements with isolated Redis state.

    Used by: `uv run python -m scripts.load_overhead`.
    Changing this: runs the measurement against shared Redis state.
    Test: `uv run python -m scripts.load_overhead`.
    """
    if not os.environ.get("DATABASE_URL") or not os.environ.get("REDIS_URL"):
        raise SystemExit("DATABASE_URL and REDIS_URL are required")
    with _isolated_redis():
        _main()


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--client":
        try:
            import uvloop
            _run = uvloop.run
        except ImportError:
            _run = asyncio.run
        print(json.dumps(_run(_streams(sys.argv[2], sys.stdin.readline().strip()))))
    else:
        main()
