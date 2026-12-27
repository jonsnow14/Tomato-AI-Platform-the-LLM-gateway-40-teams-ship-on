"""Policy order and the outbound model for one provider.

Prices are stored as rupees per 1K tokens. Sarvam list prices are already rupees
per 1M, so they are divided by 1000. USD list prices are multiplied by USD_INR
and then divided by 1000.
"""

from __future__ import annotations

import os
import random
from decimal import Decimal

from shared.providers import Provider

POLICIES = ("cheapest", "fastest", "best_quality")
# Cold start has no time-to-first-token samples. Groq is first.
FASTEST_SEED = ("groq", "xai", "sarvam", "openai", "gemini")
# Until an eval run writes quality:rank, xAI leads and Groq is the fallback.
QUALITY_SEED = ("xai", "groq", "sarvam", "openai", "gemini")
RETRY_JITTER_S = 0.1


def normalize_policy(policy: str) -> str:
    """Return the policy when it is cheapest, fastest, or best_quality. Anything else
    becomes best_quality.

    Used by: order_providers and model_for.
    Changing this: sends a team with a typo or a future policy name down a different order. The
    teams.policy check constraint allows only the three names.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
    if policy in POLICIES:
        return policy
    return "best_quality"


def usd_inr() -> Decimal:
    """Read USD_INR as a Decimal. A missing, blank, non-numeric, or non-positive value
    becomes 84.

    Used by: order_providers for the cheapest policy when the caller does not pass a rate.
    rupees_per_1k receives that rate.
    Changing this: re-ranks cheapest. Sarvam prices are already rupees and do not use this rate. USD
    prices do.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
    raw = os.environ.get("USD_INR", "84").strip() or "84"
    try:
        value = Decimal(raw)
    except Exception:
        return Decimal("84")
    if value <= 0:
        return Decimal("84")
    return value


def rupees_per_1k(amount_per_1m: str, currency: str, rate: Decimal) -> Decimal:
    """Convert a per-1M price to rupees per 1K. USD is multiplied by the rate first. INR is
    only divided by 1000.

    Used by: _price_key, which ranks providers for the cheapest policy.
    Changing this: changes the cheapest order. At USD_INR 84 the order is sarvam, groq, openai, xai by
    lowest output rupees per 1K, then input.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies tests/test_routing.py::test_same_output_price_breaks_ties_on_input`.
    """
    amount = Decimal(amount_per_1m)
    if currency == "usd":
        amount *= rate
    return amount / Decimal(1000)


def _price_key(provider: Provider, rate: Decimal) -> tuple[Decimal, Decimal, str]:
    """Rank one provider by the cheapest model it lists: output rupees per 1K, then input
    rupees per 1K, then the provider name.

    Used by: order_providers when the policy is cheapest.
    Changing this: changes which provider is tried first for a cheapest team. The tie break is the
    lower input price, then the name.
    Test: `uv run pytest tests/test_routing.py::test_same_output_price_breaks_ties_on_input`.
    """
    ranked: tuple[Decimal, Decimal] | None = None
    for model in provider.models:
        output = rupees_per_1k(model.output_per_1m, model.currency, rate)
        input_ = rupees_per_1k(model.input_per_1m, model.currency, rate)
        pair = (output, input_)
        if ranked is None or pair < ranked:
            ranked = pair
    if ranked is None:
        ranked = (Decimal("Infinity"), Decimal("Infinity"))
    return (ranked[0], ranked[1], provider.name)


def _named(providers: tuple[Provider, ...] | list[Provider], names: tuple[str, ...]) -> list[str]:
    """Return seed names that are present in the given provider list, in seed order.

    Used by: _fastest_names and _quality_names.
    Changing this: drops a provider that was removed from the catalog, or keeps a seed name that is no
    longer loaded. Both change fallback order.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
    present = {provider.name for provider in providers}
    return [name for name in names if name in present]


def order_providers(
    providers: tuple[Provider, ...] | list[Provider],
    policy: str,
    latency_p50: dict[str, float],
    quality: dict[str, float],
    rate: Decimal | None = None,
) -> list[Provider]:
    """Return providers in the order one policy tries them. The caller still pins a known
    model id to the front.

    Used by: gateway.chat.chat_completions and cold_primary. Tests call it directly.
    Changing this: changes which vendor is tried first and who the fallback is. cheapest uses price,
    fastest uses p50 latency with the Groq seed, best_quality uses quality:rank or the
    xAI seed.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default`.
    """
    by_name = {provider.name: provider for provider in providers}
    chosen = normalize_policy(policy)
    if chosen == "cheapest":
        names = [
            provider.name
            for provider in sorted(providers, key=lambda item: _price_key(item, rate or usd_inr()))
        ]
    elif chosen == "fastest":
        names = _fastest_names(providers, latency_p50)
    else:
        names = _quality_names(providers, quality)
    return [by_name[name] for name in names]


def _fastest_names(providers: tuple[Provider, ...] | list[Provider], latency_p50: dict[str, float]) -> list[str]:
    """Order providers by p50 latency. With no samples, use the Groq seed. A sample on
    someone else does not pass Groq until Groq itself has a p50.

    Used by: order_providers when the policy is fastest.
    Changing this: changes the fastest fallback. If an xAI sample sorts ahead of an unmeasured Groq,
    the cold-start seed is lost and the chaos tests fail.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies tests/test_routing.py::test_chaos_falls_back_and_the_next_call_still_prefers_the_policy`.
    """
    present = {provider.name for provider in providers}
    if not any(name in latency_p50 for name in present):
        return _named(providers, FASTEST_SEED)
    ordered: list[str] = []
    if "groq" in present and "groq" not in latency_p50:
        ordered.append("groq")
    measured = [name for name in present if name in latency_p50 and name not in ordered]
    measured.sort(key=lambda name: (latency_p50[name], name))
    rest = [
        name
        for name in _named(providers, FASTEST_SEED)
        if name not in ordered and name not in measured
    ]
    return ordered + measured + rest


def _quality_names(providers: tuple[Provider, ...] | list[Provider], quality: dict[str, float]) -> list[str]:
    """Order providers by quality score, higher first. With no scores, use the xAI seed.
    Unranked names keep that seed order after the ranked ones.

    Used by: order_providers when the policy is best_quality. Scores come from Redis hash
    quality:rank. The eval runner writes that hash. This function only reads the map it is given.
    Changing this: changes the default team order. New teams are best_quality, so this is the order a
    normal request uses until an eval run writes ranks.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
    ranked = [provider.name for provider in providers if provider.name in quality]
    if not ranked:
        return _named(providers, QUALITY_SEED)
    ranked.sort(key=lambda name: (-quality[name], name))
    rest = [name for name in _named(providers, QUALITY_SEED) if name not in ranked]
    return ranked + rest


def pin_primary(order: list[Provider], requested: str) -> list[Provider]:
    """Move the provider that lists the requested model id to the front. auto, a blank id,
    and an unknown id leave the order as it is.

    Used by: gateway.chat.chat_completions and cold_primary. Tests call it for gpt-6-luna on the
    cheapest order.
    Changing this: sends a known model id to a provider that does not list it, or fails to prefer the
    provider that does. The id is not forwarded to the next vendor.
    Test: `uv run pytest tests/test_routing.py::test_a_known_model_is_pinned_and_retry_after_wins tests/test_routing.py::test_chaos_on_a_pinned_model_sends_the_other_providers_default`.
    """
    if not requested or requested == "auto":
        return list(order)
    for index, provider in enumerate(order):
        if requested in provider.model_ids():
            return [provider, *order[:index], *order[index + 1 :]]
    return list(order)


def model_for(provider: Provider, requested: str, policy: str) -> str:
    """Choose the outbound model for one hop. Use the requested id when this provider lists
    it. Otherwise use that provider's policy default.

    Used by: gateway.chat._one_provider and cold_primary.
    Changing this: changes the model string sent upstream. auto and unknown ids become the policy
    default. A pinned id stays only on the provider that lists it.
    Test: `uv run pytest tests/test_gateway_contract.py::test_auto_uses_xai_default_and_a_known_model_stays_pinned tests/test_routing.py::test_cheapest_and_measured_fastest_pick_that_providers_default`.
    """
    if requested and requested != "auto" and requested in provider.model_ids():
        return requested
    return provider.default_model(normalize_policy(policy))


def cold_primary(requested: str, policy: str, providers: tuple[Provider, ...]) -> tuple[Provider, str]:
    """Return the first provider and model for a policy when there are no latency samples
    and no quality ranks.

    Used by: shared.providers.resolve_target. The live chat path does not call it.
    Changing this: affects only callers of resolve_target. Live routing passes measured latency and
    quality into order_providers.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
    ordered = pin_primary(order_providers(providers, policy, {}, {}), requested)
    provider = ordered[0]
    return provider, model_for(provider, requested, policy)


def retry_wait_s(
    retry_index: int,
    retry_after_s: float | None,
    remaining_s: float,
    jitter_s: float | None = None,
) -> float | None:
    """Return how long to sleep before the next try on the same provider, or None when the
    wait would use up the deadline.

    Used by: gateway.chat._one_provider after a retryable failure. The first retry waits 200 ms
    and the second waits 800 ms, plus up to 100 ms of jitter. A shorter Retry-After
    replaces that.
    Changing this: changes retry timing. Returning a wait that exceeds the remaining deadline makes the
    request miss its budget. Ignoring Retry-After hammers a provider that asked for a
    pause.
    Test: `uv run pytest tests/test_routing.py::test_a_known_model_is_pinned_and_retry_after_wins`.
    """
    base = 0.2 if retry_index <= 1 else 0.8
    if jitter_s is None:
        jitter_s = random.uniform(0, RETRY_JITTER_S)
    wait = base + max(0.0, jitter_s)
    if retry_after_s is not None and 0 <= retry_after_s < remaining_s:
        wait = retry_after_s
    if wait >= remaining_s:
        return None
    return wait
