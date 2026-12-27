from gateway.chat import router as chat_router
from gateway.judge import JudgeMode
from gateway.demo import PublicDemo
from shared.embed import load_embedder
from shared.health import health_app
from shared.ready import ping_redis

load_embedder()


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
app.add_middleware(JudgeMode)
app.add_middleware(PublicDemo)
