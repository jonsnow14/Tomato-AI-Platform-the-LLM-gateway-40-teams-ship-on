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
FASTEST_SEED = ("groq", "xai", "sarvam", "openai")
# Until an eval run writes quality:rank, xAI leads and Groq is the fallback.
QUALITY_SEED = ("xai", "groq", "sarvam", "openai")
RETRY_JITTER_S = 0.1


def normalize_policy(policy: str) -> str:
    if policy in POLICIES:
        return policy
    return "best_quality"


def usd_inr() -> Decimal:
    raw = os.environ.get("USD_INR", "84").strip() or "84"
    try:
        value = Decimal(raw)
    except Exception:
        return Decimal("84")
    if value <= 0:
        return Decimal("84")
    return value


def rupees_per_1k(amount_per_1m: str, currency: str, rate: Decimal) -> Decimal:
    amount = Decimal(amount_per_1m)
    if currency == "usd":
        amount *= rate
    return amount / Decimal(1000)


def _price_key(provider: Provider, rate: Decimal) -> tuple[Decimal, Decimal, str]:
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
    present = {provider.name for provider in providers}
    return [name for name in names if name in present]


def order_providers(
    providers: tuple[Provider, ...] | list[Provider],
    policy: str,
    latency_p50: dict[str, float],
    quality: dict[str, float],
    rate: Decimal | None = None,
) -> list[Provider]:
    """Providers in the order this policy tries them. The caller pins a known model."""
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
    """Cold start keeps Groq first until Groq itself has a sample.

    A sample from the fallback must not dethrone that seed. Once Groq has a
    p50, everyone with a sample is ordered by that p50.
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
    ranked = [provider.name for provider in providers if provider.name in quality]
    if not ranked:
        return _named(providers, QUALITY_SEED)
    ranked.sort(key=lambda name: (-quality[name], name))
    rest = [name for name in _named(providers, QUALITY_SEED) if name not in ranked]
    return ranked + rest


def pin_primary(order: list[Provider], requested: str) -> list[Provider]:
    """A known model id starts on the provider that lists it. The rest keep policy order."""
    if not requested or requested == "auto":
        return list(order)
    for index, provider in enumerate(order):
        if requested in provider.model_ids():
            return [provider, *order[:index], *order[index + 1 :]]
    return list(order)


def model_for(provider: Provider, requested: str, policy: str) -> str:
    if requested and requested != "auto" and requested in provider.model_ids():
        return requested
    return provider.default_model(normalize_policy(policy))


def cold_primary(requested: str, policy: str, providers: tuple[Provider, ...]) -> tuple[Provider, str]:
    ordered = pin_primary(order_providers(providers, policy, {}, {}), requested)
    provider = ordered[0]
    return provider, model_for(provider, requested, policy)


def retry_wait_s(
    retry_index: int,
    retry_after_s: float | None,
    remaining_s: float,
    jitter_s: float | None = None,
) -> float | None:
    """Wait before retry_index 1 (200 ms) or 2 (800 ms). A shorter Retry-After wins.

    Returns None when the wait would use up the request deadline.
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
