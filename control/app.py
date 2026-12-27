from control.admin import router as admin_router
from control.security import ControlSecurity
from control.dashboard import router as dashboard_router
from control.demo import router as demo_router
from control.hooks import router as hooks_router
from control.mcp import router as mcp_router
from control.prompts import router as prompts_router
from shared.health import health_app
from shared.ready import ping_postgres


async def _probe() -> None:
    """Readiness probe for the control plane. It only pings Postgres.

    Used by: health_app as the probe for GET /readyz on the control app. Prompt, eval, and
    dashboard and admin routes are added on that same app.
    Changing this: makes control /readyz check Redis or skip Postgres. This process does not serve
    chat.
    Test: `uv run pytest tests/test_health.py::test_control_readyz_fails_without_postgres tests/test_health.py::test_control_readyz_ok`.
    """
    await ping_postgres()


app = health_app("control", _probe)
app.include_router(hooks_router)
app.include_router(mcp_router)
app.include_router(demo_router)
app.include_router(prompts_router)
app.include_router(dashboard_router)
app.include_router(admin_router)
app.add_middleware(ControlSecurity)
