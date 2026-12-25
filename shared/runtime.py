"""Process entry helpers."""

from __future__ import annotations

import logging
import os
import signal
import threading

import uvicorn

from shared.migrate import apply_migrations


def configure_logging() -> None:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    # Provider calls are already logged by the gateway with the model id.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def serve(app_path: str, port: int) -> None:
    configure_logging()
    apply_migrations()
    uvicorn.run(app_path, host="0.0.0.0", port=port, log_level="info")


def idle_until_signal(logger_name: str, message: str) -> None:
    configure_logging()
    apply_migrations()
    log = logging.getLogger(logger_name)
    log.info(message)
    stop = threading.Event()

    def _stop(signum: int, _frame: object) -> None:
        log.info("received signal %s", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    stop.wait()
