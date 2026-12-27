"""Provider catalog. Model ids were copied from vendor docs on 25 December 2026.

Prices are per 1M tokens in the vendor's currency. Routing converts them to
rupees per 1K. Speech, image, and embedding ids are left out.
"""

from __future__ import annotations

import os
from contextvars import ContextVar
from dataclasses import replace
from dataclasses import dataclass

@dataclass(frozen=True)
class ModelSpec:
    """One catalog model: id, input price per 1M, output price per 1M, and currency usd or
    inr.

    Used by: load_providers, which builds the four provider catalogs. Routing converts the
    prices; this object does not.
    Changing this: changes which model ids are known and how cheapest ranks them. An id not listed here
    is not pinned to a provider. Prices are vendor list prices as of 25 December 2026.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider`.
    """
    id: str
    input_per_1m: str
    output_per_1m: str
    currency: str


@dataclass(frozen=True)
class Provider:
    """One upstream: name, base URL, vendor key, catalog, per-policy default model ids, and
    the timeout in seconds.

    Used by: load_providers, the router in gateway.chat, and the order helpers in shared.routing.
    An empty api_key means the provider is skipped as unconfigured.
    Changing this: changes the object chat sends to the vendor. base_url and api_key come from the
    environment at load time. timeout_s is PROVIDER_TIMEOUT_S, default 60.
    Test: `uv run pytest tests/test_routing.py tests/test_gateway_contract.py`.
    """
    name: str
    base_url: str
    api_key: str
    models: tuple[ModelSpec, ...]
    defaults: tuple[tuple[str, str], ...]
    timeout_s: float

    def model_ids(self) -> tuple[str, ...]:
        """Return the catalog model ids for this provider, in catalog order.

        Used by: shared.routing.pin_primary and shared.routing.model_for.
        Changing this: changes which requested id stays on this provider. A known id is sent only to the
        provider that lists it.
        Test: `uv run pytest tests/test_routing.py::test_a_known_model_is_pinned_and_retry_after_wins tests/test_gateway_contract.py::test_auto_uses_xai_default_and_a_known_model_stays_pinned`.
        """
        return tuple(model.id for model in self.models)

    def default_model(self, policy: str) -> str:
        """Return this provider's model id for a policy. An unknown policy name uses the
        best_quality entry.

        Used by: shared.routing.model_for, and gateway.chat._one_provider when a 400 says the
        requested model is missing.
        Changing this: changes the model sent when the client says auto, names an unknown id, or names a
        model this provider does not list. Each provider's defaults live in load_providers.
        Test: `uv run pytest tests/test_gateway_contract.py::test_auto_uses_xai_default_and_a_known_model_stays_pinned tests/test_routing.py::test_retries_then_the_next_provider_and_a_missing_model_swaps_once`.
        """
        table = dict(self.defaults)
        return table.get(policy) or table["best_quality"]


def _spec(
    name: str,
    base_url: str,
    key_env: str,
    models: tuple[ModelSpec, ...],
    defaults: tuple[tuple[str, str], ...],
) -> Provider:
    """Build one Provider. <NAME>_BASE_URL overrides the default origin. <key_env> supplies
    the vendor key. PROVIDER_TIMEOUT_S overrides 60.

    Used by: load_providers, once per provider, on every call.
    Changing this: changes the origin, the key, or the timeout for every provider. The base URL is
    stripped of a trailing slash. An empty key is kept and later skipped.
    Test: `uv run pytest tests/test_gateway_contract.py::test_stream_and_tool_call_for_each_provider tests/test_routing.py::test_a_real_timeout_opens_the_breaker_and_a_probe_closes_it`.
    """
    override = os.environ.get(f"{name.upper()}_BASE_URL", "").strip()
    timeout = float(os.environ.get("PROVIDER_TIMEOUT_S", "60"))
    return Provider(
        name=name,
        base_url=(override or base_url).rstrip("/"),
        api_key=os.environ.get(key_env, ""),
        models=models,
        defaults=defaults,
        timeout_s=timeout,
    )


judge_mode: ContextVar[bool] = ContextVar("judge_mode", default=False)


_PROVIDER_ENV_KEYS = (
    "XAI_API_KEY", "XAI_BASE_URL",
    "GROQ_API_KEY", "GROQ_BASE_URL",
    "SARVAM_API_KEY", "SARVAM_BASE_URL",
    "OPENAI_API_KEY", "OPENAI_BASE_URL",
    "GEMINI_API_KEY", "GEMINI_BASE_URL",
    "PROVIDER_TIMEOUT_S", "TOMATO_JUDGE_MOCK_URL",
)
_PROVIDER_CACHE: tuple[tuple[object, ...], tuple[Provider, ...]] | None = None


def load_providers() -> tuple[Provider, ...]:
    global _PROVIDER_CACHE
    env = os.environ
    sig = (judge_mode.get(), *(env.get(k) for k in _PROVIDER_ENV_KEYS))
    cached = _PROVIDER_CACHE
    if cached is not None and cached[0] == sig:
        return cached[1]
    result = _load_providers_uncached()
    _PROVIDER_CACHE = (sig, result)
    return result


def _load_providers_uncached() -> tuple[Provider, ...]:
    """Return live providers, or the private mock for an authenticated verification request."""
    providers = _load_providers()
    if judge_mode.get():
        mock = os.environ.get("TOMATO_JUDGE_MOCK_URL", "").strip()
        if not mock:
            raise RuntimeError("TOMATO_JUDGE_MOCK_URL is required for verification mode")
        return tuple(replace(p, base_url=mock, api_key="judge-mock") for p in providers)
    return providers


def _load_providers() -> tuple[Provider, ...]:
    """Read the xAI, Groq, Sarvam, and OpenAI catalogs from the environment. Prices are per
    1M tokens in the vendor currency.

    Used by: gateway.chat.chat_completions, provider_names, resolve_target, and the routing
    tests. Chat calls it on each request, not at import.
    Changing this: changes the model ids, prices, default models, and default origins. Speech, image,
    and embedding ids are omitted on purpose. Llama ids with no public price are omitted
    on purpose.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
    providers = (
        _spec(
            "xai",
            # Roadmap origin. XAI_BASE_URL overrides this, including https://api.grok.com/v1.
            "https://api.x.ai/v1",
            "XAI_API_KEY",
            (
                ModelSpec("grok-4.3", "1.25", "2.50", "usd"),
                ModelSpec("grok-4.5", "2.00", "6.00", "usd"),
                ModelSpec("grok-4.6", "2.00", "6.00", "usd"),
                ModelSpec("grok-4.7", "2.00", "6.00", "usd"),
            ),
            (
                ("cheapest", "grok-4.3"),
                ("fastest", "grok-4.3"),
                ("best_quality", "grok-4.7"),
            ),
        ),
        _spec(
            "groq",
            "https://api.groq.com/openai/v1",
            "GROQ_API_KEY",
            (
                ModelSpec("openai/gpt-oss-20b", "0.17", "0.36", "usd"),
                ModelSpec("openai/gpt-oss-120b", "0.33", "0.71", "usd"),
            ),
            (
                ("cheapest", "openai/gpt-oss-20b"),
                ("fastest", "openai/gpt-oss-20b"),
                ("best_quality", "openai/gpt-oss-120b"),
            ),
        ),
        _spec(
            "sarvam",
            "https://api.sarvam.ai/v2",
            "SARVAM_API_KEY",
            (
                ModelSpec("sarvam-105b", "10", "25", "inr"),
                ModelSpec("sarvam-105b-conversations", "10", "25", "inr"),
                ModelSpec("glm5.3-flash", "13.5", "45", "inr"),
                ModelSpec("gemma4", "35", "90", "inr"),
                ModelSpec("deepseekv4.1-flash-1214", "14", "55", "inr"),
                ModelSpec("deepseekv4.1-flash-1017", "14", "55", "inr"),
                ModelSpec("deepseekv4.1-flash-1017-interactive", "14", "55", "inr"),
                ModelSpec("glm5.3", "126", "390", "inr"),
                ModelSpec("qwen38-27b", "18", "230", "inr"),
            ),
            (
                ("cheapest", "sarvam-105b"),
                ("fastest", "deepseekv4.1-flash-1017-interactive"),
                ("best_quality", "sarvam-105b"),
            ),
        ),
        _spec(
            "openai",
            "https://api.openai.com/v1",
            "OPENAI_API_KEY",
            (
                ModelSpec("gpt-6-luna", "0.10", "0.50", "usd"),
                ModelSpec("gpt-6.1-terra", "1", "5", "usd"),
                ModelSpec("gpt-6.2-sol", "2", "10", "usd"),
                ModelSpec("gpt-6.3-astra", "8", "40", "usd"),
            ),
            (
                ("cheapest", "gpt-6-luna"),
                ("fastest", "gpt-6.1-terra"),
                ("best_quality", "gpt-6.3-astra"),
            ),
        ),
    )
    if os.environ.get("GEMINI_API_KEY", "").strip() and not judge_mode.get():
        providers += (
            _spec(
                "gemini",
                "https://generativelanguage.googleapis.com/v1beta/openai",
                "GEMINI_API_KEY",
                (ModelSpec("gemini-3.5-flash-lite", "0.30", "2.50", "usd"),),
                (
                    ("cheapest", "gemini-3.5-flash-lite"),
                    ("fastest", "gemini-3.5-flash-lite"),
                    ("best_quality", "gemini-3.5-flash-lite"),
                ),
            ),
        )
    return providers


def provider_names() -> list[str]:
    """Return the four provider names in catalog order: xai, groq, sarvam, openai.

    Used by: control.hooks.list_providers for GET /api/eval/providers.
    Changing this: changes the list the eval harness sees. The order is the order load_providers
    returns, not the routing order.
    Test: `uv run pytest tests/test_gateway_contract.py::test_hooks_create_a_key_and_list_providers`.
    """
    return [provider.name for provider in load_providers()]


def resolve_target(requested: str, policy: str, providers: tuple[Provider, ...] | None = None) -> tuple[Provider, str]:
    """Pick a cold-start primary provider and model, with no latency samples and no quality
    ranks.

    Used by: nothing on the live request path. gateway.chat uses order_providers, pin_primary,
    and the breaker instead. This wraps shared.routing.cold_primary.
    Changing this: does not change a live completion unless a caller starts using it. It ignores chaos,
    retries, and measured latency.
    Test: `uv run pytest tests/test_routing.py::test_prices_rank_cheapest_and_seeds_cover_the_other_policies`.
    """
    from shared.routing import cold_primary

    chosen = providers if providers is not None else load_providers()
    return cold_primary(requested, policy, chosen)
