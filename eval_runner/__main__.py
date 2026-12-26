import asyncio

from eval_runner.runner import run_forever
from shared.migrate import apply_migrations
from shared.runtime import configure_logging


def main() -> None:
    """Apply migrations and score pending eval runs until SIGTERM or SIGINT.

    Used by: python -m eval_runner. Compose does not start this process.
    Changing this: makes the process exit before it scores a run, or skips migrations so
    the first claim fails. The runner calls the gateway and does not call vendors itself.
    Test: `uv run pytest tests/test_prompts.py`.
    """
    configure_logging()
    apply_migrations()
    asyncio.run(run_forever())


if __name__ == "__main__":
    main()
