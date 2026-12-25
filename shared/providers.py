"""Provider catalog. Model ids were copied from vendor docs on 25 December 2026.

Prices are per 1M tokens in the vendor's currency. Routing converts them to
rupees per 1K. Speech, image, and embedding ids are left out.
"""

from __future__ import annotations

import os
from dataclasses import dataclass

@dataclass(frozen=True)
class ModelSpec:
    id: str
    input_per_1m: str
    output_per_1m: str
    currency: str


@dataclass(frozen=True)
class Provider:
    name: str
    base_url: str
    api_key: str
    models: tuple[ModelSpec, ...]
    defaults: tuple[tuple[str, str], ...]
    timeout_s: float

    def model_ids(self) -> tuple[str, ...]:
        return tuple(model.id for model in self.models)

    def default_model(self, policy: str) -> str:
        table = dict(self.defaults)
        return table.get(policy) or table["best_quality"]


def _spec(
    name: str,
    base_url: str,
    key_env: str,
    models: tuple[ModelSpec, ...],
    defaults: tuple[tuple[str, str], ...],
) -> Provider:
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


def load_providers() -> tuple[Provider, ...]:
    """Read the four providers from the environment on each call."""
    return (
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


def provider_names() -> list[str]:
    return [provider.name for provider in load_providers()]


def resolve_target(requested: str, policy: str, providers: tuple[Provider, ...] | None = None) -> tuple[Provider, str]:
    """Cold-start primary. Live routing adds latency, rank, chaos, and the breaker."""
    from shared.routing import cold_primary

    chosen = providers if providers is not None else load_providers()
    return cold_primary(requested, policy, chosen)
