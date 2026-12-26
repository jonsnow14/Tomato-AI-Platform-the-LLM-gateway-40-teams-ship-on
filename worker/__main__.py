import asyncio

from shared.migrate import apply_migrations
from shared.runtime import configure_logging
from worker.consumer import run_forever


def main() -> None:
    """Apply migrations and consume the traces stream until a stop signal.

    Used by: python -m worker and the worker service in docker-compose.yml.
    Changing this: leaves the worker idle, so dashboard rows never appear, or skips migrations
    and the insert fails. The gateway does not wait on this process.
    Test: `uv run pytest tests/test_traces.py`.
    """
    configure_logging()
    apply_migrations()
    asyncio.run(run_forever())


if __name__ == "__main__":
    main()
