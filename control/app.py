from control.hooks import router as hooks_router
from shared.health import health_app
from shared.ready import ping_postgres


async def _probe() -> None:
    await ping_postgres()


app = health_app("control", _probe)
app.include_router(hooks_router)
