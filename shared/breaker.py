"""Per-provider circuit breaker shared through Redis.

Failures are provider 429, 5xx, timeout, and connect errors. Chaos skips and
other 4xx responses do not call this. A half-open probe is one SET NX.
"""

from __future__ import annotations

import logging
import os
import time
import uuid

from redis.asyncio import Redis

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
    return int(time.time() * 1000)


def _client() -> Redis:
    return Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)


def breaker_key(provider: str) -> str:
    return f"breaker:{provider}"


def _events_key(provider: str) -> str:
    return f"breaker:{provider}:events"


def _probe_key(provider: str) -> str:
    return f"breaker:{provider}:probe"


async def begin_call(provider: str) -> str:
    """Return call, probe, or skip. Redis errors fail open so a blip does not 503 every team."""
    client = _client()
    try:
        result = await client.eval(_BEGIN, 2, breaker_key(provider), _probe_key(provider), str(now_ms()), str(PROBE_TTL_S))
    except Exception as exc:
        log.warning("breaker read failed provider=%s (%s)", provider, exc.__class__.__name__)
        return "call"
    finally:
        await client.aclose()
    if result in {"call", "probe", "skip"}:
        return str(result)
    return "call"


async def record_outcome(provider: str, kind: str) -> None:
    """kind is ok or fail. Half-open success closes and clears the window."""
    if kind not in {"ok", "fail"}:
        return
    member = f"{kind}:{now_ms()}:{uuid.uuid4().hex}"
    client = _client()
    try:
        result = await client.eval(
            _RECORD,
            3,
            breaker_key(provider),
            _events_key(provider),
            _probe_key(provider),
            str(now_ms()),
            kind,
            str(WINDOW_MS),
            str(OPEN_MS_START),
            str(OPEN_MS_MAX),
            member,
        )
    except Exception as exc:
        log.warning("breaker record failed provider=%s (%s)", provider, exc.__class__.__name__)
        return
    finally:
        await client.aclose()
    if result == "opened":
        log.info("breaker open provider=%s", provider)
    elif result == "closed":
        log.info("breaker closed provider=%s", provider)


async def release_probe(provider: str) -> None:
    """Drop a half-open lock when the attempt was not a counted outcome."""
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
    finally:
        await client.aclose()


async def latency_p50(names: list[str]) -> dict[str, float]:
    if not names:
        return {}
    client = _client()
    try:
        pipe = client.pipeline()
        for name in names:
            pipe.lrange(f"latency:{name}", 0, 31)
        rows = await pipe.execute()
    except Exception as exc:
        log.warning("latency read failed (%s)", exc.__class__.__name__)
        return {}
    finally:
        await client.aclose()
    found: dict[str, float] = {}
    for name, samples in zip(names, rows, strict=True):
        values: list[float] = []
        for sample in samples or []:
            try:
                values.append(float(sample))
            except (TypeError, ValueError):
                continue
        if not values:
            continue
        values.sort()
        found[name] = values[(len(values) - 1) // 2]
    return found


async def record_ttft(provider: str, ttft_ms: int) -> None:
    if ttft_ms < 0:
        return
    client = _client()
    try:
        key = f"latency:{provider}"
        await client.lpush(key, str(ttft_ms))
        await client.ltrim(key, 0, 31)
    except Exception as exc:
        log.warning("latency record failed provider=%s (%s)", provider, exc.__class__.__name__)
    finally:
        await client.aclose()


async def quality_ranks() -> dict[str, float]:
    client = _client()
    try:
        raw = await client.hgetall("quality:rank")
    except Exception as exc:
        log.warning("quality rank read failed (%s)", exc.__class__.__name__)
        return {}
    finally:
        await client.aclose()
    ranks: dict[str, float] = {}
    for name, score in raw.items():
        try:
            ranks[str(name)] = float(score)
        except (TypeError, ValueError):
            continue
    return ranks
