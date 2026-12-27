"""Nearest-rank percentile used by the load measurement."""

from __future__ import annotations

import time

from scripts.load_mock import handler_time_ms
from scripts.load_overhead import p95


def test_p95_uses_the_nearest_rank() -> None:
    """Assert p95 is ceil(0.95 * n) - 1, and the mock header clock is non-negative.

    Used by: pytest. Production code does not call it.
    Changing this: lets the README publish a lower sample than the 95th of 50 runs.
    An empty list is 0. This test does not open a socket.
    Test: `uv run pytest tests/test_load.py::test_p95_uses_the_nearest_rank`.
    """
    assert p95([]) == 0
    assert p95([1, 2, 3, 4, 5]) == 5
    assert p95([float(number) for number in range(1, 51)]) == 48
    assert float(handler_time_ms(time.perf_counter())) >= 0
