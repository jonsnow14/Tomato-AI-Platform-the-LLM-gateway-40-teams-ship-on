import logging

from shared.runtime import configure_logging


def main() -> None:
    configure_logging()
    logging.getLogger("refund-agent").info("refund-agent starts in phase 8")
    raise SystemExit(0)


if __name__ == "__main__":
    main()
