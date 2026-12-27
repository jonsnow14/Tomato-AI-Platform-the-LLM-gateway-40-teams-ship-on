"""Run the whole application in one process on a free Render web service."""

from __future__ import annotations

import asyncio
import logging
import os
import threading
from contextlib import asynccontextmanager, suppress
from http.server import ThreadingHTTPServer
from urllib.parse import urlsplit

from starlette.datastructures import Headers
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse

from shared import wakeup

log = logging.getLogger("render")


def configure() -> None:
    """Require public authentication and configure the single-process deployment."""
    if not os.environ.get("TOMATO_ADMIN_TOKEN", "").strip():
        raise RuntimeError("TOMATO_ADMIN_TOKEN is required")
    database = os.environ.get("DATABASE_URL", "").strip()
    redis = os.environ.get("REDIS_URL", "").strip()
    if not database or not redis:
        raise RuntimeError("DATABASE_URL and REDIS_URL are required")
    db = urlsplit(database)
    if db.scheme not in {"postgres", "postgresql"} or not db.password or db.password == "tomato":
        raise RuntimeError("DATABASE_URL must be a Postgres URL with a non-default password")
    if urlsplit(redis).scheme not in {"redis", "rediss"}:
        raise RuntimeError("REDIS_URL must be the Redis TCP URL (rediss://...), not the Upstash REST URL")
    os.environ["TOMATO_REQUIRE_ADMIN"] = "1"
    os.environ["TOMATO_RENDER"] = "1"
    os.environ.setdefault("CACHE_EMBED", "fastembed")
    os.environ.setdefault("TOMATO_TRACE_TIMEOUT_MS", "2000")
    port = int(os.environ.get("PORT", "10000"))
    os.environ["GATEWAY_URL"] = f"http://127.0.0.1:{port}"
    from shared.demo import enabled as demo_enabled

    if os.environ.get("TOMATO_JUDGE_TOKEN", "") or demo_enabled():
        os.environ["TOMATO_JUDGE_MOCK_URL"] = "http://127.0.0.1:8092/v1"


async def worker_loop(name: str, interval: float = 3600.0) -> None:
    """Process work at startup, on local notifications, and after failures.

    There is no periodic database or Redis polling while idle.
    """
    from eval_runner.runner import claim_run, finish
    from worker.consumer import consume_available

    event = wakeup.register(name)
    event.set()
    try:
        while True:
            await event.wait()
            event.clear()
            delay = 1.0
            while True:
                try:
                    if name == "traces":
                        while await consume_available(block_ms=1):
                            pass
                    else:
                        while True:
                            claimed = await asyncio.to_thread(claim_run, None)
                            if claimed is None:
                                break
                            try:
                                await finish(claimed)
                            except Exception as exc:
                                log.warning("eval run failed (%s)", exc.__class__.__name__)
                    break
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    log.warning("%s worker failed (%s); retrying", name, exc.__class__.__name__)
                    await asyncio.sleep(delay)
                    delay = min(delay * 2, 60.0)
    finally:
        wakeup.unregister(name)


def recover_interrupted_evals() -> None:
    """Requeue evaluations interrupted when the previous single instance stopped."""
    import psycopg

    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=15) as conn:
        conn.execute("UPDATE eval_runs SET status = 'pending' WHERE status = 'running'")


def within(path: str, prefix: str) -> bool:
    return path == prefix or path.startswith(prefix + "/")


class Combined:
    def __init__(self) -> None:
        from agent.app import app as agent
        from control.app import app as control
        from gateway.app import app as gateway

        self.agent = agent
        self.control = control
        self.gateway = gateway

    async def refund(self, scope, receive, send) -> None:
        from shared.security import is_admin, is_judge

        headers = Headers(scope=scope)
        if scope.get("method") != "POST":
            await PlainTextResponse("method not allowed", status_code=405)(scope, receive, send)
            return
        if not (is_admin(headers) or is_judge(headers)):
            await JSONResponse(
                {"error": {"message": "Authentication required", "type": "invalid_request_error",
                           "code": "admin_required"}},
                status_code=401,
                headers={"WWW-Authenticate": 'Basic realm="Tomato admin", charset="UTF-8"'},
            )(scope, receive, send)
            return
        request = Request(scope)
        origin = request.headers.get("origin")
        if origin and not (headers.get("x-tomato-admin-token") or headers.get("x-tomato-judge-token")):
            allowed = {os.environ.get("PUBLIC_ORIGIN", "").rstrip("/")}
            if origin.rstrip("/") not in allowed and urlsplit(origin).netloc != headers.get("host", ""):
                await PlainTextResponse("cross-origin request rejected", status_code=403)(scope, receive, send)
                return

        judge = "x-tomato-judge-token" in headers
        from shared.providers import judge_mode

        if judge and not is_judge(headers):
            await JSONResponse({"error": "invalid verification token"}, status_code=401)(scope, receive, send)
            return

        async def labeled(message):
            if judge and message["type"] == "http.response.start":
                from starlette.datastructures import MutableHeaders

                MutableHeaders(scope=message)["X-Tomato-Provider-Mode"] = "mock"
            await send(message)

        forwarded = dict(scope)
        forwarded["path"] = "/refund"
        forwarded["raw_path"] = b"/refund"
        # The agent calls the gateway over HTTP. Forward verification mode through
        # the context variable used by the agent client.
        token = judge_mode.set(judge)
        try:
            await self.agent(forwarded, receive, labeled)
        finally:
            judge_mode.reset(token)

    async def __call__(self, scope, receive, send) -> None:
        if scope["type"] == "lifespan":
            await self.lifespan(receive, send)
            return
        if scope["type"] != "http":
            return
        from shared.judge_view import JudgeViewSecurity

        await JudgeViewSecurity(self._dispatch, service="control")(scope, receive, send)

    async def _dispatch(self, scope, receive, send) -> None:
        path = scope.get("path", "")
        if path == "/healthz" or within(path, "/v1"):
            await self.gateway(scope, receive, send)
        elif any(within(path, p) for p in ("/api/eval", "/api/prompts", "/admin", "/dashboard", "/mcp")):
            await self.control(scope, receive, send)
        elif path == "/api/agent/refund":
            await self.refund(scope, receive, send)
        else:
            await PlainTextResponse("not found", status_code=404)(scope, receive, send)

    async def lifespan(self, receive, send) -> None:
        tasks: list[asyncio.Task] = []
        mock = None
        while True:
            message = await receive()
            if message["type"] == "lifespan.startup":
                try:
                    from shared.demo import enabled as demo_enabled

                    if os.environ.get("TOMATO_JUDGE_TOKEN", "") or demo_enabled():
                        from scripts.judge_mock import _Handler

                        mock = ThreadingHTTPServer(("127.0.0.1", 8092), _Handler)
                        threading.Thread(target=mock.serve_forever, daemon=True).start()
                    await asyncio.to_thread(recover_interrupted_evals)
                    tasks = [
                        asyncio.create_task(worker_loop("traces")),
                        asyncio.create_task(worker_loop("evals")),
                    ]
                except Exception as exc:
                    log.error("startup failed (%s)", exc.__class__.__name__)
                    await send({"type": "lifespan.startup.failed", "message": exc.__class__.__name__})
                    return
                await send({"type": "lifespan.startup.complete"})
            elif message["type"] == "lifespan.shutdown":
                for task in tasks:
                    task.cancel()
                for task in tasks:
                    with suppress(asyncio.CancelledError):
                        await task
                if mock is not None:
                    await asyncio.to_thread(mock.shutdown)
                    mock.server_close()
                await send({"type": "lifespan.shutdown.complete"})
                return


def main() -> None:
    configure()
    import uvicorn

    from shared.migrate import apply_migrations
    from shared.runtime import configure_logging

    configure_logging()
    apply_migrations()
    uvicorn.run(
        Combined(),
        host="0.0.0.0",
        port=int(os.environ.get("PORT", "10000")),
        log_level="info",
        access_log=False,
        timeout_graceful_shutdown=20,
    )


if __name__ == "__main__":
    main()
