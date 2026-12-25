from gateway.chat import router as chat_router
from shared.health import health_app
from shared.ready import ping_redis


async def _probe() -> None:
    await ping_redis()


app = health_app("gateway", _probe)
app.include_router(chat_router)
