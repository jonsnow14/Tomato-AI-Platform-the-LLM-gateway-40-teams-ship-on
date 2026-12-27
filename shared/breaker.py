"""Per-provider circuit breaker shared through Redis.

Failures are provider 429, 5xx, timeout, and connect errors. Chaos skips and
other 4xx responses do not call this. A half-open probe is one SET NX.
"""

from __future__ import annotations

import asyncio
import logging
import time
import uuid

from redis.asyncio import Redis

from shared.fast_redis import fast_redis
from shared.redis_client import command_client

log = logging.getLogger("gateway.breaker")

WINDOW_MS = 30_000
OPEN_MS_START = 30_000
OPEN_MS_MAX = 300_000
PROBE_TTL_S = 70

_RECORD = """
local key = KEYS[1]
local events = KEYS[2]
local probe = KEYS[3]
local now = tonumber(ARGV[1])
local kind = ARGV[2]
local window = tonumber(ARGV[3])
local open_start = tonumber(ARGV[4])
local open_max = tonumber(ARGV[5])
local member = ARGV[6]

redis.call('ZADD', events, now, member)
redis.call('ZREMRANGEBYSCORE', events, '-inf', now - window)

local function open_ms_of(default_ms)
  local raw = redis.call('HGET', key, 'open_ms')
  local parsed = tonumber(raw)
  if parsed == nil or parsed < default_ms then
    return default_ms
  end
  return parsed
end

local state = redis.call('HGET', key, 'state')
if state == 'half_open' then
  redis.call('DEL', probe)
  if kind == 'ok' then
    redis.call('DEL', events)
    redis.call('HSET', key, 'state', 'closed', 'open_until_ms', '0', 'open_ms', tostring(open_start))
    return 'closed'
  end
  local open_ms = math.min(open_ms_of(open_start) * 2, open_max)
  redis.call('HSET', key, 'state', 'open', 'open_until_ms', tostring(now + open_ms), 'open_ms', tostring(open_ms))
  return 'opened'
end

local members = redis.call('ZRANGE', events, 0, -1)
local total = #members
local fails = 0
for i = 1, total do
  if string.sub(members[i], 1, 5) == 'fail:' then
    fails = fails + 1
  end
end
if total >= 5 and fails * 2 >= total then
  local open_ms = open_ms_of(open_start)
  redis.call('HSET', key, 'state', 'open', 'open_until_ms', tostring(now + open_ms), 'open_ms', tostring(open_ms))
  return 'opened'
end
if state == false or state == nil or state == '' then
  redis.call('HSET', key, 'state', 'closed', 'open_until_ms', '0', 'open_ms', tostring(open_start))
end
return 'kept'
"""

_BEGIN = """
local key = KEYS[1]
local probe = KEYS[2]
local now = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])

local state = redis.call('HGET', key, 'state')
if state == false or state == nil or state == '' or state == 'closed' then
  return 'call'
end
local open_until = tonumber(redis.call('HGET', key, 'open_until_ms')) or 0
if state == 'open' and now < open_until then
  return 'skip'
end
if state == 'half_open' and redis.call('EXISTS', probe) == 1 then
  return 'skip'
end
if redis.call('SET', probe, '1', 'NX', 'EX', ttl) then
  redis.call('HSET', key, 'state', 'half_open')
  return 'probe'
end
return 'skip'
"""

_RELEASE = """
local key = KEYS[1]
local probe = KEYS[2]
local now = ARGV[1]
local open_start = ARGV[2]
if redis.call('HGET', key, 'state') ~= 'half_open' then
  return 'no'
end
local open_ms = redis.call('HGET', key, 'open_ms')
if open_ms == false or open_ms == nil then
  open_ms = open_start
end
redis.call('HSET', key, 'state', 'open', 'open_until_ms', now, 'open_ms', open_ms)
redis.call('DEL', probe)
return 'released'
"""


def now_ms() -> int:
    """Return the current Unix time in milliseconds. Tests replace this function to move
    the open window.

    Used by: begin_call, record_outcome, and release_probe. Tests patch shared.breaker.now_ms.
    Changing this: changes when an open breaker becomes eligible for a probe. Patch the name in this
    module, not time.time, because the call sites read now_ms from here.
    Test: `uv run pytest tests/test_routing.py::test_a_failed_probe_doubles_the_open_window tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
    """
    return int(time.time() * 1000)


def _client() -> Redis:
    """Return the shared Redis client for this event loop.

    Used by: every breaker function that talks to Redis. Auth and budget use the same pool.
    Changing this: opens a connection per breaker read. decode_responses must stay on,
    because the Lua results are compared to strings. Callers must not close the client.
    Test: `uv run pytest tests/test_routing.py`.
    """
    return command_client()


def _isolated(provider: str) -> str:
    from shared.demo import public_demo

    return "public-demo-" + provider if public_demo.get() else provider


def breaker_key(provider: str) -> str:
    """Return the Redis hash key breaker:<provider> holding state, open_until_ms, and
    open_ms.

    Used by: begin_call, record_outcome, release_probe, and tests/test_routing.py::_routing_keys.
    Changing this: splits the breaker state from the events the Lua scripts update. Tests that delete
    the old key would leave the new key in place.
    Test: `uv run pytest tests/test_routing.py::test_a_failed_probe_doubles_the_open_window`.
    """
    return f"breaker:{_isolated(provider)}"


def _events_key(provider: str) -> str:
    """Return the Redis sorted set breaker:<provider>:events. Members are fail:<ms>:<uuid>
    or ok:<ms>:<uuid>.

    Used by: record_outcome. The score is the time in milliseconds.
    Changing this: makes the 30 second failure window look empty, so a provider that should open stays
    closed.
    Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once tests/test_routing.py::test_other_4xx_is_final_and_does_not_count`.
    """
    return f"breaker:{_isolated(provider)}:events"


def _probe_key(provider: str) -> str:
    """Return the Redis key breaker:<provider>:probe. begin_call sets it with SET NX EX 70
    so only one half-open call runs.

    Used by: begin_call, record_outcome, and release_probe.
    Changing this: lets two probes through, or strands a provider in half_open until the key expires.
    Test: `uv run pytest tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
    """
    return f"breaker:{_isolated(provider)}:probe"


async def begin_call(provider: str) -> str:
    """Decide whether a provider call may proceed. Return call, probe, or skip. A Redis
    error returns call so one blip does not 503 every team.

    Used by: gateway.chat.chat_completions before _one_provider. skip counts as a failure for the
    final 503 choice. Chaos skips do not call this.
    Changing this: changes who is skipped while the breaker is open. Returning skip for a healthy
    provider drops that vendor. Returning call while open disables the breaker.
    Test: `uv run pytest tests/test_routing.py::test_a_failed_probe_doubles_the_open_window tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
    """
    try:
        result = await fast_redis().evalsha_or_load(
            _BEGIN,
            keys=[breaker_key(provider), _probe_key(provider)],
            args=[str(now_ms()), str(PROBE_TTL_S)],
        )
    except Exception as exc:
        log.warning("breaker read failed provider=%s (%s)", provider, exc.__class__.__name__)
        return "call"
    if result in {"call", "probe", "skip"}:
        return str(result)
    return "call"


async def record_outcome(provider: str, kind: str) -> None:
    """Record ok or fail in the 30 second window. Five outcomes with at least half failures
    open the breaker for open_ms. A failed probe doubles that, up to 5 minutes.

    Used by: gateway.chat after a retryable attempt, a finished stream, and a successful
    non-stream response. Chaos and ordinary 4xx must not call it. kind other than ok or
    fail is ignored.
    Changing this: opens or closes the breaker on the wrong calls. Counting a 400 or a chaos skip opens
    a healthy provider. Forgetting a failure keeps a down provider in the rotation.
    Test: `uv run pytest tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once tests/test_routing.py::test_a_failed_probe_doubles_the_open_window`.
    """
    if kind not in {"ok", "fail"}:
        return
    member = f"{kind}:{now_ms()}:{uuid.uuid4().hex}"
    try:
        result = await fast_redis().evalsha_or_load(
            _RECORD,
            keys=[breaker_key(provider), _events_key(provider), _probe_key(provider)],
            args=[
                str(now_ms()),
                kind,
                str(WINDOW_MS),
                str(OPEN_MS_START),
                str(OPEN_MS_MAX),
                member,
            ],
        )
    except Exception as exc:
        log.warning("breaker record failed provider=%s (%s)", provider, exc.__class__.__name__)
        return
    if result == "opened":
        log.info("breaker open provider=%s", provider)
    elif result == "closed":
        log.info("breaker closed provider=%s", provider)


async def release_probe(provider: str) -> None:
    """If this provider is half_open, set it open with open_until equal to now and delete
    the probe key. Do not double the open window.

    Used by: gateway.chat._one_provider when the deadline is already gone, when the provider
    returns a normal 4xx, or when a missing-model retry is exhausted.
    Changing this: leaves the probe lock held for up to 70 seconds, so later calls skip, or doubles the
    open window on a 4xx that is not a breaker failure.
    Test: `uv run pytest tests/test_routing.py::test_other_4xx_is_final_and_does_not_count tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
    """
    client = _client()
    try:
        await client.eval(
            _RELEASE,
            2,
            breaker_key(provider),
            _probe_key(provider),
            str(now_ms()),
            str(OPEN_MS_START),
        )
    except Exception as exc:
        log.warning("breaker release failed provider=%s (%s)", provider, exc.__class__.__name__)


def _lower_median(samples: object) -> float | None:
    """Return the lower median of one provider's latency samples, or None when none parse.

    Used by: latency_p50 and read_route_bundle. Non-numeric samples are skipped.
    Changing this: changes the fastest order. The lower median matches the routing tests.
    An empty list is None, which leaves that provider on the cold-start seed.
    Test: `uv run pytest tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default`.
    """
    if not isinstance(samples, list):
        return None
    values: list[float] = []
    for sample in samples:
        try:
            values.append(float(sample))
        except (TypeError, ValueError):
            continue
    if not values:
        return None
    values.sort()
    return values[(len(values) - 1) // 2]


def _ranks(raw: object) -> dict[str, float]:
    """Return provider name to score from a quality:rank hash. Bad values are skipped.

    Used by: quality_ranks and read_route_bundle.
    Changing this: changes the best_quality order once an eval run has written scores.
    A non-dict is an empty map, which keeps the xAI seed.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
    if not isinstance(raw, dict):
        return {}
    ranks: dict[str, float] = {}
    for name, score in raw.items():
        try:
            ranks[str(name)] = float(score)
        except (TypeError, ValueError):
            continue
    return ranks


_ROUTE_BUNDLE = """
local snap = redis.call('GET', KEYS[1])
local q = redis.call('HGETALL', KEYS[2])
local n = tonumber(ARGV[1])
local out = {snap or false, q}
for i = 1, n do
  local raw = redis.call('LRANGE', KEYS[2 + i], 0, 31)
  local nums = {}
  for j = 1, #raw do
    local v = tonumber(raw[j])
    if v ~= nil and v >= 0 then
      nums[#nums + 1] = v
    end
  end
  if #nums > 0 then
    table.sort(nums)
    local idx = math.floor((#nums - 1) / 2) + 1
    out[#out + 1] = tostring(nums[idx])
  else
    out[#out + 1] = false
  end
end
for i = 1, n do
  local st = redis.call('HGET', KEYS[2 + n + i], 'state')
  out[#out + 1] = st or ''
end
return out
"""

_inflight_bundles: dict[tuple[int, str, tuple[str, ...]], asyncio.Future[tuple[str | None, dict[str, float], dict[str, float], dict[str, str]]]] = {}


async def _fetch_route_bundle(
    snapshot_key: str,
    names: list[str],
) -> tuple[str | None, dict[str, float], dict[str, float], dict[str, str]]:
    n = len(names)
    keys = [snapshot_key, "quality:rank"]
    for name in names:
        keys.append(f"latency:{_isolated(name)}")
    for name in names:
        keys.append(breaker_key(name))
    rows = await fast_redis().evalsha_or_load(_ROUTE_BUNDLE, keys, [str(n)])
    raw = rows[0]
    snapshot = raw if isinstance(raw, str) else None
    q_raw = rows[1]
    q_map: dict[str, object] = {}
    if isinstance(q_raw, list):
        for i in range(0, len(q_raw) - 1, 2):
            q_map[str(q_raw[i])] = q_raw[i + 1]
    elif isinstance(q_raw, dict):
        q_map = q_raw
    quality = _ranks(q_map)
    latency: dict[str, float] = {}
    for idx, name in enumerate(names):
        med = rows[2 + idx]
        if med is not None and med is not False:
            try:
                latency[name] = float(med)
            except (TypeError, ValueError):
                pass
    states: dict[str, str] = {}
    offset = 2 + n
    for idx, name in enumerate(names):
        st = rows[offset + idx]
        states[name] = "" if not st else str(st)
    return snapshot, latency, quality, states


async def read_route_bundle(
    snapshot_key: str,
    names: list[str],
) -> tuple[str | None, dict[str, float], dict[str, float], dict[str, str]]:
    """Read the auth snapshot, latency medians, quality ranks, and breaker states in one
    Redis EVALSHA round trip, coalescing identical concurrent in-flight reads.

    Used by: gateway.chat._route_bundle. Never caches past completion, so sequential calls
    always observe fresh Redis state.
    Test: `uv run pytest tests/test_routing.py tests/test_gateway_contract.py`.
    """
    loop = asyncio.get_running_loop()
    key = (id(loop), snapshot_key, tuple(names))
    existing = _inflight_bundles.get(key)
    if existing is not None:
        return await asyncio.shield(existing)
    fut: asyncio.Future[tuple[str | None, dict[str, float], dict[str, float], dict[str, str]]] = loop.create_future()
    _inflight_bundles[key] = fut
    try:
        result = await _fetch_route_bundle(snapshot_key, names)
        if not fut.done():
            fut.set_result(result)
        return result
    except BaseException as exc:
        if not fut.done():
            fut.set_exception(exc)
            fut.exception()
        raise
    finally:
        if _inflight_bundles.get(key) is fut:
            _inflight_bundles.pop(key, None)


async def latency_p50(names: list[str]) -> dict[str, float]:
    """Return the lower-median of the last 32 latency samples for each named provider. A
    Redis error returns an empty map.

    Used by: gateway.chat.chat_completions, which passes the result to order_providers for the
    fastest policy.
    Changing this: changes the fastest order. The lower median matches the routing tests. An empty map
    means the cold Groq seed is used.
    Test: `uv run pytest tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
    if not names:
        return {}
    client = _client()
    try:
        pipe = client.pipeline(transaction=False)
        for name in names:
            pipe.lrange(f"latency:{_isolated(name)}", 0, 31)
        rows = await pipe.execute()
    except Exception as exc:
        log.warning("latency read failed (%s)", exc.__class__.__name__)
        return {}
    found: dict[str, float] = {}
    for name, samples in zip(names, rows, strict=True):
        median = _lower_median(samples)
        if median is not None:
            found[name] = median
    return found


async def record_ttft(provider: str, ttft_ms: int) -> None:
    """Push one time-to-first-token sample, in milliseconds, onto latency:<provider> and
    keep the newest 32. Negative values are ignored.

    Used by: gateway.chat after a successful non-stream response and after a clean stream. A
    mid-stream failure does not record a sample.
    Changing this: changes later fastest decisions. Recording failures as latency, or trimming fewer
    than 32, moves the p50 the tests seed by hand.
    Test: `uv run pytest tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default`.
    """
    if ttft_ms < 0:
        return
    try:
        key = f"latency:{_isolated(provider)}"
        fr = fast_redis()
        await asyncio.gather(
            fr.execute("LPUSH", key, str(ttft_ms)),
            fr.execute("LTRIM", key, "0", "31"),
        )
    except Exception as exc:
        log.warning("latency record failed provider=%s (%s)", provider, exc.__class__.__name__)


async def quality_ranks() -> dict[str, float]:
    """Read Redis hash quality:rank as provider name to score. A Redis error or a bad value
    is skipped. The eval runner writes the hash. This function only reads it.

    Used by: gateway.chat.chat_completions, which passes the map to order_providers for
    best_quality.
    Changing this: changes the best_quality order once an eval run has written scores. Higher scores go
    first. An empty map keeps the xAI seed.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
    client = _client()
    try:
        raw = await client.hgetall("quality:rank")
    except Exception as exc:
        log.warning("quality rank read failed (%s)", exc.__class__.__name__)
        return {}
    return _ranks(raw)
