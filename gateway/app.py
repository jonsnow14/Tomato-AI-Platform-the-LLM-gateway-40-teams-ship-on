from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from gateway.chat import chat_completions, router as chat_router
from gateway.judge import JudgeMode
from gateway.demo import PublicDemo
from shared.embed import load_embedder
from shared.health import health_app
from shared.ready import ping_redis

load_embedder()


class _ChatFastPath:
    """Dispatch POST /v1/chat/completions directly without FastAPI/Starlette router overhead."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope.get("method") == "POST" and scope.get("path") == "/v1/chat/completions":
            try:
                response = await chat_completions(Request(scope, receive))
            except Exception:
                response = JSONResponse(
                    {"error": {"message": "Internal server error", "type": "server_error", "code": "internal_error"}},
                    status_code=500,
                )
            await response(scope, receive, send)
            return
        await self.app(scope, receive, send)


async def _probe() -> None:
    """Readiness probe for the gateway. It only pings Redis.

    Used by: health_app as the probe for GET /readyz on the gateway app. Chat routes are added on
    that same app after health_app returns.
    Changing this: makes gateway /readyz check the wrong dependency. Postgres is not required for this
    probe.
    Test: `uv run pytest tests/test_health.py::test_gateway_readyz_fails_without_redis tests/test_health.py::test_gateway_readyz_ok`.
    """
    await ping_redis()


app = health_app("gateway", _probe)
app.include_router(chat_router)
app.add_middleware(_ChatFastPath)
app.add_middleware(JudgeMode)
app.add_middleware(PublicDemo)
