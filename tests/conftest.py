"""Suite defaults. Cache tests and the rest of the suite stay offline."""

from __future__ import annotations

import os

# Hash vectors are deterministic and do not download FastEmbed weights.
os.environ["CACHE_EMBED"] = "hash"
