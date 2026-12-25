import logging

from shared.runtime import configure_logging


def main() -> None:
    """Log that the refund agent starts in phase 8, then exit 0. It does not issue refunds.

    Used by: python -m agent. It is not a Compose service yet.
    Changing this: makes the placeholder fail its exit check or start agent work that belongs to a
    later phase.
    Test: `uv run python -m agent`.
    """
    configure_logging()
    logging.getLogger("refund-agent").info("refund-agent starts in phase 8")
    raise SystemExit(0)


if __name__ == "__main__":
    main()
