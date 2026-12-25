import logging

from shared.runtime import configure_logging


def main() -> None:
    """Log that the eval runner starts in phase 6, then exit 0. It does not score models.

    Used by: python -m eval_runner. It is not a Compose service yet.
    Changing this: makes the placeholder fail its exit check or start work that belongs to a later
    phase.
    Test: `uv run python -m eval_runner`.
    """
    configure_logging()
    logging.getLogger("eval-runner").info("eval-runner starts in phase 6")
    raise SystemExit(0)


if __name__ == "__main__":
    main()
