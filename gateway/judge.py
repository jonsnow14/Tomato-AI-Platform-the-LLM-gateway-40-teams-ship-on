"""Select the private verification provider for authenticated requests only."""

from __future__ import annotations

import os

from starlette.datastructures import Headers, MutableHeaders
from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from shared.providers import judge_mode
from shared.security import is_judge


class JudgeMode:
    """Keep verification traffic separate from normal provider traffic."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        if not any(k == b"x-tomato-judge-token" for k, _ in scope.get("headers", ())):
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        if not is_judge(headers):
            response = JSONResponse(
                {"error": {"message": "Invalid verification token", "type": "invalid_request_error",
                           "code": "invalid_judge_token"}},
                status_code=401,
            )
            await response(scope, receive, send)
            return
        if not os.environ.get("TOMATO_JUDGE_MOCK_URL", "").strip():
            response = JSONResponse(
                {"error": {"message": "Verification provider is not configured",
                           "type": "server_error", "code": "judge_not_configured"}},
                status_code=503,
            )
            await response(scope, receive, send)
            return

        async def labeled(message: Message) -> None:
            if message["type"] == "http.response.start":
                MutableHeaders(scope=message)["X-Tomato-Provider-Mode"] = "mock"
            await send(message)

        token = judge_mode.set(True)
        try:
            await self.app(scope, receive, labeled)
        finally:
            judge_mode.reset(token)
