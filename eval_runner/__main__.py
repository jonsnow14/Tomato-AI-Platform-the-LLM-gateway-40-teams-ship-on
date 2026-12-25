import logging

from shared.runtime import configure_logging


def main() -> None:
    configure_logging()
    logging.getLogger("eval-runner").info("eval-runner starts in phase 6")
    raise SystemExit(0)


if __name__ == "__main__":
    main()
