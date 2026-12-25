"""Liveness and readiness routes shared by gateway and control."""

from __future__ import annotations

import logging
from collections.abc import Awaitable, Callable

from fastapi import FastAPI, Response

Probe = Callable[[], Awaitable[None]]


def health_app(service: str, probe: Probe) -> FastAPI:
    app = FastAPI(title=f"Tomato {service}")
    log = logging.getLogger(service)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        return {"status": "ok", "service": service}

    @app.get("/readyz")
    async def readyz(response: Response) -> dict[str, str]:
        try:
            await probe()
        except Exception as exc:
            log.warning("%s not ready (%s)", service, exc.__class__.__name__)
            response.status_code = 503
            return {"status": "unavailable", "service": service}
        return {"status": "ok", "service": service}

    return app
