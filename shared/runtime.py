"""Process entry helpers."""

from __future__ import annotations

import logging
import os
import signal
import threading

import uvicorn

from shared.migrate import apply_migrations


def configure_logging() -> None:
    """Configure the root logger from LOG_LEVEL and set httpx and httpcore to WARNING so
    provider URLs are not logged twice.

    Used by: serve, idle_until_signal, worker.main, eval_runner.main, and agent.main.
    Changing this: changes every process log line. Lowering the httpx level prints outbound URLs on the
    hot path. The gateway already logs team, provider, and model.
    Test: `uv run python -m gateway`.
    """
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    # Provider calls are already logged by the gateway with the model id.
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)


def check_public_secrets() -> None:
    """Refuse to serve a public VM with the local development database password."""
    if not os.environ.get("VM_PUBLIC_IP", ""):
        return
    from urllib.parse import urlsplit

    password = urlsplit(os.environ.get("DATABASE_URL", "")).password
    if not password or password == "tomato":
        raise RuntimeError("Set a strong POSTGRES_PASSWORD before starting the public VM")
    if not os.environ.get("TOMATO_ADMIN_TOKEN", ""):
        raise RuntimeError("Set TOMATO_ADMIN_TOKEN before starting the public VM")


def serve(app_path: str, port: int) -> None:
    """Configure logging, apply migrations, then run one ASGI app on 0.0.0.0 at the given
    port.

    Used by: gateway.__main__.main for gateway.app:app on 8080, control.__main__.main for
    control.app:app on 8081, and agent.__main__.main for agent.app:app on 8090.
    Changing this: changes startup order or the bind address. Skipping migrations lets a process serve
    traffic on an old schema. Binding a different host makes Compose unable to reach it.
    Test: `uv run pytest tests/test_migrate.py tests/test_health.py`.
    """
    configure_logging()
    if app_path == "control.app:app":
        check_public_secrets()
    apply_migrations()
    uvicorn.run(app_path, host="0.0.0.0", port=port, log_level="info")


def idle_until_signal(logger_name: str, message: str) -> None:
    """Configure logging, apply migrations, log one line, and block until SIGTERM or
    SIGINT.

    Used by: nothing in the running processes. The trace worker consumes the stream instead of
    waiting here. The helper remains for a process that should apply migrations and wait.
    Changing this: changes how a waiting process stops. If the handler does not set the event,
    the process waits until it is killed. Skipping migrations lets it start before the schema exists.
    Test: `uv run pytest tests/test_traces.py`.
    """
    configure_logging()
    apply_migrations()
    log = logging.getLogger(logger_name)
    log.info(message)
    stop = threading.Event()

    def _stop(signum: int, _frame: object) -> None:
        """Log the signal number and set the event that idle_until_signal is waiting on.

        Used by: the SIGTERM and SIGINT handlers registered by idle_until_signal.
        Changing this: leaves a process that still calls idle_until_signal running after a stop
        signal when the event is not set. The trace worker does not use this handler.
        Test: `uv run pytest tests/test_traces.py`.
        """
        log.info("received signal %s", signum)
        stop.set()

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    stop.wait()
