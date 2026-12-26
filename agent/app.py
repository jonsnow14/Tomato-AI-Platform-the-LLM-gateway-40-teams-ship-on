"""HTTP entry for the refund agent. Operators post a message. Tools stay inside the process."""

from __future__ import annotations

from fastapi import Request
from fastapi.responses import JSONResponse

from agent.loop import RefundError, decide
from shared.health import health_app
from shared.ready import ping_postgres


async def _probe() -> None:
    """Readiness probe for the refund agent. It checks Postgres, where the mock orders live.

    Used by: health_app as the probe for GET /readyz on this app. Caddy does not publish this
    process. The agent is not a Compose service.
    Changing this: makes /readyz skip the orders database. GET /healthz still does not call it.
    Test: `uv run pytest tests/test_agent.py::test_agent_healthz`.
    """
    await ping_postgres()


app = health_app("refund-agent", _probe)


@app.post("/refund")
async def refund(request: Request) -> JSONResponse:
    """POST /refund. Run one operator message through the gateway and return the decision.

    Used by: an operator client. The body is {"message": "..."}. The response is
    {"decision": "..."}. The token map is not a field.
    Changing this: echoes the raw message in an error, or skips the gateway. A missing
    message is 400. A failed turn is 502 and does not include the operator text.
    Test: `uv run pytest tests/test_agent.py::test_refund_requires_a_message tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    try:
        body = await request.json()
    except Exception:
        return JSONResponse(status_code=400, content={"error": "invalid_body"})
    if not isinstance(body, dict):
        return JSONResponse(status_code=400, content={"error": "invalid_body"})
    message = body.get("message")
    if not isinstance(message, str) or not message.strip():
        return JSONResponse(status_code=400, content={"error": "message is required"})
    try:
        decision = await decide(message)
    except RefundError:
        return JSONResponse(status_code=502, content={"error": "refund_failed"})
    return JSONResponse({"decision": decision})
