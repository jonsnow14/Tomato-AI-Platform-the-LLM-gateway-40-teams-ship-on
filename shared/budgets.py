"""RPM window and team budget holds.

Balances are remaining milli-rupees and tokens. Eval-hook teams do not refill.
A team with budget_refill set is reset to its cap when window_start is older
than 24 hours, inside the reserve script.
"""

from __future__ import annotations

import json
import logging
import os
import time
import uuid
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_DOWN

from redis.asyncio import Redis

from shared.auth import TeamKey
from shared.fast_redis import fast_redis
from shared.redis_client import command_client
from shared.providers import ModelSpec, Provider
from shared.routing import model_for, rupees_per_1k, usd_inr

log = logging.getLogger("gateway.budget")

RPM_WINDOW_MS = 60_000
HOLD_GRACE_MS = 30_000
DEFAULT_OUTPUT_CAP = 512

_RESERVE = """
local rpm = KEYS[1]
local inr = KEYS[2]
local tokens_key = KEYS[3]
local inflight = KEYS[4]
local window_key = KEYS[5]
local hold = KEYS[6]
local held_key = KEYS[7]
local now = tonumber(ARGV[1])
local rpm_limit = tonumber(ARGV[2])
local request_id = ARGV[3]
local reserve_milli = tonumber(ARGV[4])
local reserve_tokens = tonumber(ARGV[5])
local expiry = tonumber(ARGV[6])
local cap_milli = tonumber(ARGV[7])
local cap_tokens = tonumber(ARGV[8])
local refill = tonumber(ARGV[9])
local prefix = ARGV[10]

if redis.call('EXISTS', inr) == 0 then
  redis.call('SET', inr, cap_milli)
  redis.call('SET', tokens_key, cap_tokens)
  redis.call('SET', window_key, now)
  redis.call('DEL', held_key)
end

if refill == 1 then
  local started = tonumber(redis.call('GET', window_key)) or now
  if now - started >= 86400000 then
    redis.call('SET', inr, cap_milli)
    redis.call('SET', tokens_key, cap_tokens)
    redis.call('SET', window_key, now)
  end
end

local expired = redis.call('ZRANGEBYSCORE', inflight, '-inf', now)
if #expired > 0 then
  local exp_m = 0
  local exp_t = 0
  for i = 1, #expired do
    local hk = prefix .. expired[i]
    local fields = redis.call('HMGET', hk, 'milli', 'tokens')
    exp_m = exp_m + (tonumber(fields[1]) or 0)
    exp_t = exp_t + (tonumber(fields[2]) or 0)
    redis.call('ZREM', inflight, expired[i])
    redis.call('DEL', hk)
  end
  if exp_m > 0 then redis.call('HINCRBY', held_key, 'milli', -exp_m) end
  if exp_t > 0 then redis.call('HINCRBY', held_key, 'tokens', -exp_t) end
end

redis.call('ZREMRANGEBYSCORE', rpm, '-inf', now - 60000)
redis.call('ZADD', rpm, now, request_id)
local count = tonumber(redis.call('ZCARD', rpm))
if count > rpm_limit then
  redis.call('ZREM', rpm, request_id)
  local oldest = redis.call('ZRANGE', rpm, 0, 0, 'WITHSCORES')
  local retry_s = 1
  if oldest[2] ~= nil then
    local wait_ms = tonumber(oldest[2]) + 60000 - now
    if wait_ms < 1000 then
      wait_ms = 1000
    end
    retry_s = math.ceil(wait_ms / 1000)
  end
  return {'rpm', tostring(retry_s)}
end

local held_milli = 0
local held_tokens = 0
if redis.call('ZCARD', inflight) == 0 then
  redis.call('DEL', held_key)
else
  local hf = redis.call('HMGET', held_key, 'milli', 'tokens')
  held_milli = math.max(0, tonumber(hf[1]) or 0)
  held_tokens = math.max(0, tonumber(hf[2]) or 0)
end

local bal_milli = tonumber(redis.call('GET', inr)) or 0
local bal_tokens = tonumber(redis.call('GET', tokens_key)) or 0
if (bal_milli - held_milli) < reserve_milli or (bal_tokens - held_tokens) < reserve_tokens then
  return {'budget', '0'}
end

redis.call('ZADD', inflight, expiry, request_id)
redis.call('HSET', hold, 'milli', reserve_milli, 'tokens', reserve_tokens)
redis.call('HINCRBY', held_key, 'milli', reserve_milli)
redis.call('HINCRBY', held_key, 'tokens', reserve_tokens)
return {'ok', '0'}
"""

_RECONCILE = """
local fields = redis.call('HMGET', KEYS[4], 'milli', 'tokens')
local removed = redis.call('ZREM', KEYS[3], ARGV[1])
local deleted = redis.call('DEL', KEYS[4])
if removed == 0 and deleted == 0 then
  return 0
end
local hm = tonumber(fields[1]) or 0
local ht = tonumber(fields[2]) or 0
if hm > 0 then redis.call('HINCRBY', KEYS[5], 'milli', -hm) end
if ht > 0 then redis.call('HINCRBY', KEYS[5], 'tokens', -ht) end
local bal_milli = tonumber(redis.call('GET', KEYS[1])) or 0
local bal_tokens = tonumber(redis.call('GET', KEYS[2])) or 0
local next_milli = bal_milli - tonumber(ARGV[2])
local next_tokens = bal_tokens - tonumber(ARGV[3])
if next_milli < 0 then next_milli = 0 end
if next_tokens < 0 then next_tokens = 0 end
redis.call('SET', KEYS[1], math.floor(next_milli))
redis.call('SET', KEYS[2], math.floor(next_tokens))
return 1
"""

_RELEASE = """
local fields = redis.call('HMGET', KEYS[2], 'milli', 'tokens')
local removed = redis.call('ZREM', KEYS[1], ARGV[1])
local deleted = redis.call('DEL', KEYS[2])
if removed > 0 or deleted > 0 then
  local hm = tonumber(fields[1]) or 0
  local ht = tonumber(fields[2]) or 0
  if hm > 0 then redis.call('HINCRBY', KEYS[3], 'milli', -hm) end
  if ht > 0 then redis.call('HINCRBY', KEYS[3], 'tokens', -ht) end
end
return 1
"""


class BudgetUnavailable(Exception):
    """Redis could not run a budget script.

    Used by: reserve, reconcile, and release_hold. gateway.chat turns it into a 503.
    Changing this: changes which exception the chat path treats as a failed budget check. Other
    exceptions are not caught as a budget outage.
    Test: `uv run pytest tests/test_budgets.py`.
    """


@dataclass
class Hold:
    """One in-flight reservation for a team.

    Used by: reserve, then gateway.chat until it reconciles or releases the hold. settled stops a
    second debit.
    Changing this: drops a field the reconcile script or the estimate needs. request_id is the
    inflight member, not the provider completion id.
    Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """

    team_id: str
    request_id: str
    input_tokens: int
    output_cap: int
    reserve_milli: int
    reserve_tokens: int
    expiry_ms: int
    settled: bool = False


@dataclass
class ReserveDecision:
    """Result of one atomic RPM check and budget reserve.

    Used by: gateway.chat.chat_completions. kind is ok, rpm, or budget.
    Changing this: changes which 429 the client sees. retry_after is seconds for the RPM header.
    Test: `uv run pytest tests/test_budgets.py::test_tiny_rpm_and_budget_return_429`.
    """

    kind: str
    retry_after: int = 0
    hold: Hold | None = None


def now_ms() -> int:
    """Return the current Unix time in milliseconds. Tests replace this to move holds and the RPM window.

    Used by: reserve, to score the RPM entry and the hold expiry.
    Changing this: changes when a hold expires and when an RPM timestamp leaves the 60 second window.
    Patch this name, not time.time.
    Test: `uv run pytest tests/test_budgets.py::test_tiny_rpm_and_budget_return_429 tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """
    return int(time.time() * 1000)


def request_deadline_s(provider_timeout_s: float, retries: int, pad_s: float) -> float:
    """Return the request deadline in seconds. REQUEST_DEADLINE_S overrides the computed budget.

    Used by: gateway.chat.chat_completions. The default fits retries full provider timeouts plus pad.
    Changing this: shortens or lengthens every completion and the hold expiry, which is this deadline
    plus 30 seconds. An empty override keeps the computed deadline.
    Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
    """
    raw = os.environ.get("REQUEST_DEADLINE_S", "").strip()
    if raw:
        try:
            value = float(raw)
        except ValueError:
            value = 0
        if value > 0:
            return value
    return provider_timeout_s * (retries + 1) + pad_s


def _piece_tokens(value: object) -> int:
    """Count tokens in one string, list, or content object as ceil(characters / 4).

    Used by: count_input_tokens and count_output_tokens.
    Changing this: changes the reserved input and the estimated debit when a provider omits usage.
    Test: `uv run pytest tests/test_budgets.py::test_prices_and_token_count`.
    """
    if value is None:
        return 0
    if isinstance(value, str):
        if not value:
            return 0
        return (len(value) + 3) // 4
    if isinstance(value, list):
        return sum(_piece_tokens(item) for item in value)
    if isinstance(value, dict):
        total = 0
        for key in ("text", "content", "arguments"):
            if key in value:
                total += _piece_tokens(value.get(key))
        return total
    return _piece_tokens(str(value))


def count_input_tokens(body: dict[str, object]) -> int:
    """Estimate input tokens from messages and tools. Each message adds one token of overhead.

    Used by: reserve_cost, before the provider call.
    Changing this: changes the reserved token and rupee hold. The result is at least 1.
    Test: `uv run pytest tests/test_budgets.py::test_prices_and_token_count`.
    """
    total = 0
    messages = body.get("messages")
    if isinstance(messages, list):
        for message in messages:
            if isinstance(message, dict):
                total += 1
                total += _piece_tokens(message.get("content"))
                total += _piece_tokens(message.get("tool_calls"))
    tools = body.get("tools")
    if tools is not None:
        total += _piece_tokens(json.dumps(tools, separators=(",", ":"), sort_keys=True))
    return max(1, total)


def count_output_tokens(text: str) -> int:
    """Estimate output tokens from text the gateway actually received.

    Used by: apply_usage when the provider sends no usage object.
    Changing this: changes the estimated debit and the stored completion_tokens on that path.
    Test: `uv run pytest tests/test_budgets.py::test_prices_and_token_count`.
    """
    return _piece_tokens(text)


def output_cap(body: dict[str, object]) -> int:
    """Return max_tokens when it is a positive integer, otherwise 512.

    Used by: reserve_cost and gateway.chat, which copies the cap into the outbound max_tokens.
    Changing this: changes how much output is reserved and how much the provider is allowed to generate.
    Test: `uv run pytest tests/test_budgets.py::test_tiny_rpm_and_budget_return_429`.
    """
    raw = body.get("max_tokens")
    if isinstance(raw, bool):
        return DEFAULT_OUTPUT_CAP
    if isinstance(raw, int) and raw > 0:
        return raw
    if isinstance(raw, float) and raw > 0 and raw.is_integer():
        return int(raw)
    return DEFAULT_OUTPUT_CAP


_CAP_CACHE: dict[str, int] = {}
_RATE_CACHE: tuple[str, Decimal] | None = None
_PRICE_CACHE: dict[tuple[str, str, str, Decimal], tuple[Decimal, Decimal]] = {}


def _cached_usd_inr() -> Decimal:
    global _RATE_CACHE
    raw = os.environ.get("USD_INR", "84")
    cached = _RATE_CACHE
    if cached is not None and cached[0] == raw:
        return cached[1]
    val = usd_inr()
    _RATE_CACHE = (raw, val)
    return val


def cap_milli(budget_inr: str) -> int:
    """Convert a rupee cap to milli-rupees, rounding down.

    Used by: reserve, as the balance written the first time a team is seen and on an admin refill.
    Changing this: gives a team more or less than its configured budget_inr. Eval teams do not refill,
    so this cap is the amount tests exhaust.
    Test: `uv run pytest tests/test_budgets.py::test_prices_and_token_count`.
    """
    cached = _CAP_CACHE.get(budget_inr)
    if cached is not None:
        return cached
    try:
        value = Decimal(budget_inr)
    except Exception:
        return 0
    if value < 0:
        return 0
    milli = value * Decimal(1000)
    res = int(milli.to_integral_value(rounding=ROUND_DOWN))
    if len(_CAP_CACHE) < 1024:
        _CAP_CACHE[budget_inr] = res
    return res


def spec_for(provider: Provider, model_id: str) -> ModelSpec:
    """Return the catalog row for a model id, or the provider's first model.

    Used by: reserve_cost and apply_usage.
    Changing this: prices the wrong model. A missing id falls back to the first catalog row.
    Test: `uv run pytest tests/test_budgets.py::test_prices_and_token_count`.
    """
    for model in provider.models:
        if model.id == model_id:
            return model
    return provider.models[0]


def milli_rupees(prompt_tokens: int, completion_tokens: int, model: ModelSpec, rate: Decimal) -> int:
    """Return the ceil of prompt and completion cost in milli-rupees.

    Used by: reserve_cost for the hold and apply_usage for the debit. One milli-rupee equals
    rupees_per_1k times tokens, because the per-1K price is already rupees per 1K.
    Changing this: under-reserves a call or debits a different amount than the price table.
    Test: `uv run pytest tests/test_budgets.py::test_prices_and_token_count`.
    """
    pk = (model.input_per_1m, model.output_per_1m, model.currency, rate)
    pair = _PRICE_CACHE.get(pk)
    if pair is None:
        pair = (rupees_per_1k(model.input_per_1m, model.currency, rate), rupees_per_1k(model.output_per_1m, model.currency, rate))
        if len(_PRICE_CACHE) < 512:
            _PRICE_CACHE[pk] = pair
    cost = Decimal(prompt_tokens) * pair[0] + Decimal(completion_tokens) * pair[1]
    if cost <= 0:
        return 0
    return int(cost.to_integral_value(rounding=ROUND_CEILING))


def reserve_cost(
    body: dict[str, object],
    providers: list[Provider],
    requested: str,
    policy: str,
    rate: Decimal | None = None,
) -> tuple[int, int, int]:
    """Return milli-rupees, tokens, and the output cap for a conservative hold.

    Used by: gateway.chat before the provider loop, and by tests that size a tiny budget.
    The milli-rupee figure is the most expensive hop among the providers that can be called.
    Changing this: lets two in-flight calls overspend, or rejects a call that would have fit.
    Test: `uv run pytest tests/test_budgets.py::test_prices_and_token_count tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """
    chosen = rate if rate is not None else _cached_usd_inr()
    prompt = count_input_tokens(body)
    cap = output_cap(body)
    worst = 0
    for provider in providers:
        model_id = model_for(provider, requested, policy)
        worst = max(worst, milli_rupees(prompt, cap, spec_for(provider, model_id), chosen))
    return worst, prompt + cap, cap


def rpm_key(key_id: str) -> str:
    """Return the Redis sorted set rpm:<key id>.

    Used by: reserve. Scores are Unix milliseconds. Members are gateway request ids.
    Changing this: splits the sliding window from the key the next check reads.
    Test: `uv run pytest tests/test_budgets.py::test_tiny_rpm_and_budget_return_429`.
    """
    return f"rpm:{key_id}"


def budget_inr_key(team_id: str) -> str:
    """Return budget:<team>:inr, the remaining milli-rupees. The key has no TTL.

    Used by: reserve and reconcile.
    Changing this: orphans the remaining balance. A missing key is initialized to the team cap.
    Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """
    return f"budget:{team_id}:inr"


def budget_tokens_key(team_id: str) -> str:
    """Return budget:<team>:tokens, the remaining tokens. The key has no TTL.

    Used by: reserve and reconcile.
    Changing this: orphans the token balance. The reserve checks this and the rupee balance.
    Test: `uv run pytest tests/test_budgets.py::test_eval_budget_does_not_refill`.
    """
    return f"budget:{team_id}:tokens"


def inflight_key(team_id: str) -> str:
    """Return the sorted set inflight:<team>. Members are request ids, scores are expiry unix ms.

    Used by: reserve, reconcile, and release_hold.
    Changing this: leaves expired holds in place or drops a live hold. Available balance subtracts
    unexpired members.
    Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """
    return f"inflight:{team_id}"


def held_key(team_id: str) -> str:
    return f"budget:{team_id}:held"


def hold_prefix(team_id: str) -> str:
    """Return the prefix inflight:<team>: for per-request hold hashes.

    Used by: the reserve script, to delete expired hashes and to read unexpired ones.
    Changing this: makes the script delete or sum the wrong keys.
    Test: `uv run pytest tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """
    return f"inflight:{team_id}:"


def window_key(team_id: str) -> str:
    """Return budget:<team>:window_start, the unix ms when the current cap window began.

    Used by: the reserve script. An admin team refills when this is at least 24 hours old.
    Changing this: refills on the wrong clock or never refills an admin team.
    Test: `uv run pytest tests/test_budgets.py::test_admin_budget_refills_after_a_day`.
    """
    return f"budget:{team_id}:window_start"


def _client() -> Redis:
    """Return the shared Redis client for this event loop.

    Used by: reserve, reconcile, and release_hold. The pool is also used for auth.
    Changing this: opens a connection per reserve. decode_responses must stay on so Lua
    results are strings. Callers must not close the client after one script.
    Test: `uv run pytest tests/test_budgets.py`.
    """
    return command_client()


def _flag(value: object) -> int:
    """Return 1 when a snapshot flag is on, otherwise 0.

    Used by: reserve, to read TeamKey.budget_refill.
    Changing this: refills an eval team or stops an admin refill. The strings true, yes, on, and 1 count.
    Test: `uv run pytest tests/test_budgets.py::test_admin_budget_refills_after_a_day tests/test_budgets.py::test_eval_budget_does_not_refill`.
    """
    if isinstance(value, bool):
        return 1 if value else 0
    if isinstance(value, int) and not isinstance(value, bool):
        return 1 if value != 0 else 0
    if isinstance(value, str) and value.strip().lower() in {"1", "true", "yes", "on"}:
        return 1
    return 0


async def reserve(
    team: TeamKey,
    body: dict[str, object],
    providers: list[Provider],
    requested: str,
    deadline_s: float,
    fixed: tuple[int, int, int] | None = None,
    fixed_input: int | None = None,
) -> ReserveDecision:
    """Drop expired holds, check RPM, and reserve a hold when the estimate fits.

    Used by: gateway.chat.chat_completions before any provider call, and again for a cache hit
    with the stored milli-rupees and token counts. The script is one Redis round trip so two
    concurrent calls cannot both spend the same balance.
    Changing this: lets a request through without a hold, or returns the wrong 429. RPM rejection
    does not reserve. Budget rejection leaves the RPM hit in the window. A cache hit passes fixed
    so a small remaining balance is not rejected by the 512-token estimate. RPM still applies.
    Test: `uv run pytest tests/test_budgets.py::test_tiny_rpm_and_budget_return_429 tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry tests/test_cache.py::test_a_hit_reserves_the_stored_cost`.
    """
    if fixed is None:
        milli, tokens, cap = reserve_cost(body, providers, requested, team.policy)
        input_tokens = max(0, tokens - cap)
    else:
        milli, tokens, cap = fixed
        input_tokens = count_input_tokens(body) if fixed_input is None else fixed_input
    milli = max(0, int(milli))
    tokens = max(0, int(tokens))
    cap = max(0, int(cap))
    input_tokens = max(0, int(input_tokens))
    request_id = uuid.uuid4().hex
    expiry = now_ms() + int(deadline_s * 1000) + HOLD_GRACE_MS
    try:
        result = await fast_redis().evalsha_or_load(
            _RESERVE,
            keys=[
                rpm_key(team.key_id),
                budget_inr_key(team.team_id),
                budget_tokens_key(team.team_id),
                inflight_key(team.team_id),
                window_key(team.team_id),
                hold_prefix(team.team_id) + request_id,
                held_key(team.team_id),
            ],
            args=[
                str(now_ms()),
                str(team.rpm),
                request_id,
                str(milli),
                str(tokens),
                str(expiry),
                str(cap_milli(team.budget_inr)),
                str(team.budget_tokens),
                str(_flag(team.budget_refill)),
                hold_prefix(team.team_id),
            ],
        )
    except Exception as exc:
        log.warning("budget reserve failed team=%s (%s)", team.team_id, exc.__class__.__name__)
        raise BudgetUnavailable from exc
    if not isinstance(result, (list, tuple)) or len(result) < 2:
        raise BudgetUnavailable
    kind = str(result[0])
    if kind == "rpm":
        try:
            retry_after = max(1, int(result[1]))
        except (TypeError, ValueError):
            retry_after = 1
        return ReserveDecision(kind="rpm", retry_after=retry_after)
    if kind == "budget":
        return ReserveDecision(kind="budget")
    if kind != "ok":
        raise BudgetUnavailable
    return ReserveDecision(
        kind="ok",
        hold=Hold(
            team_id=team.team_id,
            request_id=request_id,
            input_tokens=input_tokens,
            output_cap=cap,
            reserve_milli=milli,
            reserve_tokens=tokens,
            expiry_ms=expiry,
        ),
    )


def stored_milli(inr: str) -> int:
    """Return the ceil of a stored rupee cost in milli-rupees.

    Used by: gateway.chat when a cache hit reserves and reconciles the stored provider cost.
    Changing this: reserves a different amount than the row, so a hit that fit the stored cost
    is rejected, or a hit debits more than the provider charged.
    A blank or negative figure is 0.
    Test: `uv run pytest tests/test_cache.py::test_a_hit_reserves_the_stored_cost`.
    """
    try:
        value = Decimal(inr)
    except Exception:
        return 0
    if value <= 0:
        return 0
    return int((value * Decimal(1000)).to_integral_value(rounding=ROUND_CEILING))


async def apply_stored(
    hold: Hold | None,
    prompt_tokens: int,
    completion_tokens: int,
    inr: str,
) -> None:
    """Reconcile a cache hit to the stored token counts and rupee cost.

    Used by: gateway.chat after a cache hit is reserved. The provider price table is not used.
    Changing this: debits the 512-token estimate, or leaves the hold until expiry after a replay.
    A missing hold, or a hold already settled, returns without a second debit.
    Test: `uv run pytest tests/test_cache.py::test_a_hit_reserves_the_stored_cost tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    if hold is None or hold.settled:
        return
    try:
        await reconcile(
            hold,
            stored_milli(inr),
            max(0, prompt_tokens) + max(0, completion_tokens),
        )
    except BudgetUnavailable:
        log.warning("budget reconcile skipped team=%s", hold.team_id)
    hold.settled = True


async def reconcile(hold: Hold, debit_milli: int, debit_tokens: int) -> None:
    """Delete the hold and subtract the actual milli-rupees and tokens. A second call does nothing.

    Used by: apply_usage after a provider response or a local estimate.
    Changing this: deletes the hold without debiting, or debits twice. The balance floors at zero.
    Test: `uv run pytest tests/test_budgets.py::test_admin_budget_refills_after_a_day`.
    """
    try:
        await fast_redis().evalsha_or_load(
            _RECONCILE,
            keys=[
                budget_inr_key(hold.team_id),
                budget_tokens_key(hold.team_id),
                inflight_key(hold.team_id),
                hold_prefix(hold.team_id) + hold.request_id,
                held_key(hold.team_id),
            ],
            args=[
                hold.request_id,
                str(max(0, debit_milli)),
                str(max(0, debit_tokens)),
            ],
        )
    except Exception as exc:
        log.warning("budget reconcile failed team=%s (%s)", hold.team_id, exc.__class__.__name__)
        raise BudgetUnavailable from exc


async def release_hold(hold: Hold) -> None:
    """Delete a hold without debiting. Used when the provider returns a non-budget 4xx.

    Used by: gateway.chat._one_provider on a client error.
    Changing this: locks the reserved amount until expiry after a bad request, or debits a call that
    produced no usage.
    Test: `uv run pytest tests/test_routing.py::test_other_4xx_is_final_and_does_not_count`.
    """
    try:
        await fast_redis().evalsha_or_load(
            _RELEASE,
            keys=[
                inflight_key(hold.team_id),
                hold_prefix(hold.team_id) + hold.request_id,
                held_key(hold.team_id),
            ],
            args=[hold.request_id],
        )
    except Exception as exc:
        log.warning("budget release failed team=%s (%s)", hold.team_id, exc.__class__.__name__)
        raise BudgetUnavailable from exc


def usage_charge(
    hold: Hold,
    provider: Provider,
    outbound_model: str,
    usage: object,
    output_text: str,
) -> tuple[int, int, str, dict[str, object]]:
    """Choose provider token counts when present, otherwise the local estimate.

    Used by: apply_usage. The returned dict is what the usage record stores.
    Changing this: debits an estimate when the provider sent usage, or stores counts that do not match
    the provider payload.
    Test: `uv run pytest tests/test_budgets.py::test_stream_stores_provider_usage`.
    """
    if isinstance(usage, dict) and "prompt_tokens" in usage and "completion_tokens" in usage:
        try:
            prompt = int(usage["prompt_tokens"])  # type: ignore[arg-type]
            completion = int(usage["completion_tokens"])  # type: ignore[arg-type]
        except (TypeError, ValueError):
            prompt = -1
            completion = -1
        if prompt >= 0 and completion >= 0:
            return prompt, completion, "provider", dict(usage)
    prompt = hold.input_tokens
    completion = count_output_tokens(output_text)
    payload = {
        "prompt_tokens": prompt,
        "completion_tokens": completion,
        "total_tokens": prompt + completion,
    }
    return prompt, completion, "estimated", payload


async def apply_usage(
    hold: Hold | None,
    provider: Provider,
    outbound_model: str,
    usage: object,
    output_text: str,
) -> tuple[str, dict[str, object]] | None:
    """Reconcile a hold to provider usage or a local estimate. Return the stored usage pair.

    Used by: gateway.chat after a JSON completion and at the end of a stream. A missing hold, or a
    hold already settled, returns None.
    Changing this: leaves a successful call holding budget, or marks usage_source wrong. Provider
    counts win whenever both token fields are present.
    Test: `uv run pytest tests/test_budgets.py::test_stream_stores_provider_usage tests/test_budgets.py::test_a_dead_request_holds_budget_until_expiry`.
    """
    if hold is None or hold.settled:
        return None
    prompt, completion, source, payload = usage_charge(hold, provider, outbound_model, usage, output_text)
    cost = milli_rupees(prompt, completion, spec_for(provider, outbound_model), usd_inr())
    try:
        await reconcile(hold, cost, prompt + completion)
    except BudgetUnavailable:
        log.warning("budget reconcile skipped team=%s", hold.team_id)
    hold.settled = True
    return source, payload
