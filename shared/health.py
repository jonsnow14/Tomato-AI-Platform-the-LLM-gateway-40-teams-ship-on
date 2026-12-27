"""Liveness and readiness routes shared by gateway and control."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable

from fastapi import FastAPI, Response

Probe = Callable[[], Awaitable[None]]


def health_app(service: str, probe: Probe) -> FastAPI:
    """Build a FastAPI app named for one service, with GET /healthz and GET /readyz.
    /healthz does not call the probe.

    Used by: gateway.app and control.app. Each passes its own probe, then adds its own routes.
    Changing this: changes liveness or readiness for both processes. Public GET /healthz reaches the
    gateway copy through Caddy. Adding a dependency call to /healthz makes a dead Redis
    fail liveness.
    Test: `uv run pytest tests/test_health.py`.
    """
    app = FastAPI(title=f"Tomato {service}")
    log = logging.getLogger(service)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        """Report liveness. Return status ok and the service name, and do not touch Redis or
        Postgres.

        Used by: GET /healthz on the app from health_app. Caddy forwards public /healthz to the
        gateway.
        Changing this: changes the phase 0 health check. A different path or JSON body fails
        tests/test_health.py and any probe that expects this shape.
        Test: `uv run pytest tests/test_health.py::test_gateway_healthz tests/test_health.py::test_control_healthz`.
        """
        return {"status": "ok", "service": service}

    @app.get("/readyz")
    async def readyz(response: Response) -> dict[str, str]:
        """Report readiness. Await the probe. On any exception, log only the exception class
        and return 503 unavailable.

        Used by: GET /readyz on the gateway (Redis probe) and on control (Postgres probe). Caddy does
        not publish this path, so the public origin answers with Caddy's own 404.
        Changing this: changes when a process is taken out of rotation. Swallowing the probe error would
        keep a broken process in service.
        Test: `uv run pytest tests/test_health.py -k readyz`.
        """
        try:
            await probe()
        except Exception as exc:
            log.warning("%s not ready (%s)", service, exc.__class__.__name__)
            response.status_code = 503
            return {"status": "unavailable", "service": service}
        return {"status": "ok", "service": service}

    # Keep the read-only boundary outside middleware added by individual services.
    original_build = app.build_middleware_stack

    def build_middleware_stack():
        from shared.judge_view import JudgeViewSecurity

        return JudgeViewSecurity(original_build(), service=service)

    app.build_middleware_stack = build_middleware_stack
    return app
