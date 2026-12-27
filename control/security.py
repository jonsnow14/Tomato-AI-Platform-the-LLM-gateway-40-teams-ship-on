"""Authentication and team-creation limits for the public control plane."""

from __future__ import annotations

import os
import time
from urllib.parse import urlsplit

from redis.asyncio import Redis
from starlette.requests import Request
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Receive, Scope, Send

from shared.security import is_admin, is_judge, protection_required

_LIMIT = """
local count = redis.call('INCR', KEYS[1])
if count == 1 then
  redis.call('EXPIRE', KEYS[1], ARGV[1])
end
return count
"""


def _error(status: int, message: str, code: str, headers: dict[str, str] | None = None) -> JSONResponse:
    return JSONResponse(
        {"error": {"message": message, "type": "invalid_request_error", "code": code}},
        status_code=status,
        headers=headers,
    )


def _within(path: str, prefix: str) -> bool:
    return path == prefix or path.startswith(prefix + "/")


class ControlSecurity:
    """Protect control routes while leaving health and team creation available."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        request = Request(scope)
        path = request.url.path
        method = request.method
        from shared.judge_view import viewer_active

        if viewer_active():
            # The outer middleware authenticated this request and enforced the allowlist.
            await self.app(scope, receive, send)
            return
        admin = is_admin(request.headers)
        judge = is_judge(request.headers)
        protected = protection_required()

        if method == "POST" and path.rstrip("/") == "/api/eval/team":
            from control.hooks import hooks_enabled

            if protected and hooks_enabled() and not (admin or judge):
                response = await self._limit()
                if response is not None:
                    await response(scope, receive, send)
                    return
            await self.app(scope, receive, send)
            return

        public = path in {"/healthz", "/readyz"} or (
            method in {"GET", "HEAD"} and path == "/api/eval/providers"
        )
        # Demo routes authenticate their own isolated session keys.
        demo_path = _within(path, "/api/eval/demo")
        if not protected or public or demo_path:
            await self.app(scope, receive, send)
            return

        judge_path = (
            _within(path, "/api/prompts")
            or _within(path, "/api/eval")
            or _within(path, "/dashboard")
            or path == "/mcp"
        )
        if not admin and not (judge and judge_path):
            if not os.environ.get("TOMATO_ADMIN_TOKEN", ""):
                response = _error(503, "Admin authentication is not configured", "admin_not_configured")
            else:
                response = _error(
                    401,
                    "Admin authentication required",
                    "admin_required",
                    {"WWW-Authenticate": 'Basic realm="Tomato admin", charset="UTF-8"'},
                )
            await response(scope, receive, send)
            return

        if method not in {"GET", "HEAD", "OPTIONS"} and request.headers.get(
            "authorization", ""
        ).lower().startswith("basic "):
            origin = request.headers.get("origin")
            if origin:
                allowed = {os.environ.get("PUBLIC_ORIGIN", "").rstrip("/")}
                host = request.headers.get("host", "")
                parsed = urlsplit(origin)
                if origin.rstrip("/") not in allowed and parsed.netloc != host:
                    response = _error(403, "Cross-origin request rejected", "cross_origin")
                    await response(scope, receive, send)
                    return

        await self.app(scope, receive, send)

    async def _limit(self) -> JSONResponse | None:
        """Apply global limits; forwarded client addresses are not trusted."""
        client = None
        try:
            minute = int(os.environ.get("TOMATO_TEAM_CREATE_PER_MINUTE", "20"))
            day = int(os.environ.get("TOMATO_TEAM_CREATE_PER_DAY", "200"))
            now = int(time.time())
            client = Redis.from_url(
                os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2
            )
            for name, period, limit in (("minute", 60, minute), ("day", 86400, day)):
                window = now // period
                remaining = period - now % period
                count = int(
                    await client.eval(
                        _LIMIT, 1, f"control:create-team:{name}:{window}", str(period)
                    )
                )
                if count > limit:
                    return _error(
                        429,
                        "Too many teams created; try again later",
                        "team_creation_rate_limited",
                        {"Retry-After": str(remaining)},
                    )
            return None
        except Exception:
            return _error(503, "Team creation is temporarily unavailable", "rate_limit_unavailable")
        finally:
            if client is not None:
                await client.aclose()
