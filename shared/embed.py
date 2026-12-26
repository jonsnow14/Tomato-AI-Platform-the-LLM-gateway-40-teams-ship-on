"""Local embeddings for the semantic cache.

Production loads FastEmbed MiniLM at gateway startup. Tests set CACHE_EMBED=hash
so the suite never downloads weights. A failure is a cache miss, not a 500.
"""

from __future__ import annotations

import hashlib
import logging
import math
import os
import threading

log = logging.getLogger("gateway.embed")

DIM = 384
MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"

_model: object | None = None
_lock = threading.Lock()


def _mode() -> str:
    """Return hash or fastembed. CACHE_EMBED=hash is the offline test double.

    Used by: embed_text and load_embedder.
    Changing this: makes tests download weights, or makes production skip FastEmbed.
    Unset means fastembed.
    Test: `uv run pytest tests/test_cache.py::test_hash_embeddings_match_the_same_text`.
    """
    raw = os.environ.get("CACHE_EMBED", "fastembed").strip().lower()
    if raw == "hash":
        return "hash"
    return "fastembed"


def hash_embed(text: str) -> list[float]:
    """Return a deterministic L2-normalized 384-float vector for text.

    Used by: embed_text when CACHE_EMBED=hash. Identical text has cosine 1.
    Changing this: makes a repeated question miss, or makes two different questions
    look identical. The vector length stays 384 so it fits the cache column.
    Test: `uv run pytest tests/test_cache.py::test_hash_embeddings_match_the_same_text`.
    """
    seed = hashlib.sha256(text.encode()).digest()
    raw = bytearray()
    counter = 0
    while len(raw) < DIM * 4:
        raw.extend(hashlib.sha256(seed + counter.to_bytes(4, "little")).digest())
        counter += 1
    values: list[float] = []
    for index in range(DIM):
        chunk = raw[index * 4 : (index + 1) * 4]
        number = int.from_bytes(chunk, "little", signed=True) / 2147483648.0
        values.append(number)
    norm = math.sqrt(sum(value * value for value in values)) or 1.0
    return [value / norm for value in values]


def _cache_dir() -> str | None:
    """Return FASTEMBED_CACHE_PATH when it is set, so the image weights are reused.

    Used by: _model_embed. The Dockerfile bakes weights into that directory.
    Changing this: makes the first lookup download the model again.
    Test: `uv run pytest tests/test_cache.py::test_hash_embeddings_match_the_same_text`.
    """
    path = os.environ.get("FASTEMBED_CACHE_PATH", "").strip()
    return path or None


def _model_embed(text: str) -> list[float]:
    """Embed one string with FastEmbed MiniLM. Load the model on first use.

    Used by: embed_text in production, and by load_embedder at startup.
    Changing this: changes the vector dimension or the model. The column is vector(384).
    A lock keeps concurrent lookups off one model instance.
    Test: `uv run pytest tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    global _model
    with _lock:
        if _model is None:
            from fastembed import TextEmbedding

            cache = _cache_dir()
            if cache:
                _model = TextEmbedding(model_name=MODEL_NAME, cache_dir=cache)
            else:
                _model = TextEmbedding(model_name=MODEL_NAME)
        vector = next(iter(_model.embed([text])))  # type: ignore[attr-defined]
    values = [float(item) for item in vector]
    if len(values) != DIM:
        raise ValueError("unexpected embedding length")
    return values


def embed_text(text: str) -> list[float] | None:
    """Return a 384-float embedding, or None when the embedder fails.

    Used by: shared.cache.build_plan for an eligible request. Ineligible requests do not call this.
    Changing this: turns an embedder outage into a 500, or caches with a short vector Postgres
    will reject. None means the lookup is a miss and the provider is still called.
    Test: `uv run pytest tests/test_cache.py::test_hash_embeddings_match_the_same_text`.
    """
    try:
        if _mode() == "hash":
            return hash_embed(text)
        return _model_embed(text)
    except Exception as exc:
        log.warning("embed failed (%s)", exc.__class__.__name__)
        return None


def load_embedder() -> None:
    """Load FastEmbed once so the first eligible lookup does not download weights.

    Used by: gateway.app at import, which is process startup for the gateway.
    Changing this: leaves the first cache lookup to pay the model load. CACHE_EMBED=hash
    returns without importing FastEmbed. A load failure is logged and later lookups miss.
    Test: `uv run pytest tests/test_health.py::test_gateway_healthz`.
    """
    if _mode() == "hash":
        return
    if embed_text("warmup") is None:
        log.warning("embedder load failed")
