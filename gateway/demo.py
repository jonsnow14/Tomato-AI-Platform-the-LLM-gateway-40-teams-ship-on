"""Force public demo keys onto the mock provider and isolate their prompts."""

from __future__ import annotations

import asyncio
import json
import os

from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from shared import demo
from shared.providers import judge_mode

MAX_BODY = 16384
ALLOWED = {
    "model", "messages", "stream", "tools", "tool_choice", "temperature",
    "max_tokens", "prompt", "response_format",
}


class PublicDemo:
    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        auth_raw = None
        for k, v in scope.get("headers", ()):
            if k == b"authorization":
                auth_raw = v.decode("latin-1")
                break
        token = demo.demo_token(auth_raw)
        if token is None:
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)

        async def reject(status: int, message: str, code: str = "demo_error") -> None:
            await demo.error(status, message, code)(scope, receive, send)

        if not demo.enabled():
            await reject(401, "Public demo is disabled", "demo_disabled")
            return
        if not os.environ.get("TOMATO_JUDGE_MOCK_URL", "").strip():
            await reject(503, "Demo provider is not configured", "demo_unavailable")
            return
        if len(headers.getlist("authorization")) != 1:
            await reject(401, "Invalid demo key", "invalid_api_key")
            return
        try:
            session = await asyncio.to_thread(demo.lookup, token)
        except Exception:
            await reject(503, "Demo storage is unavailable", "demo_unavailable")
            return
        if session is None:
            await reject(401, "Demo key is invalid or expired", "invalid_api_key")
            return
        limited = await demo.request_limit(session["team_id"])
        if limited is not None:
            await limited(scope, receive, send)
            return

        raw = bytearray()
        while True:
            message = await receive()
            if message["type"] == "http.disconnect":
                return
            raw.extend(message.get("body", b""))
            if len(raw) > MAX_BODY:
                await reject(413, "Demo request body exceeds 16 KiB", "demo_body_too_large")
                return
            if not message.get("more_body", False):
                break
        try:
            body = json.loads(raw)
        except (ValueError, UnicodeDecodeError):
            await reject(400, "Request body must be JSON", "invalid_json")
            return
        if not isinstance(body, dict):
            await reject(400, "Request body must be a JSON object", "invalid_body")
            return
        if set(body) - ALLOWED:
            await reject(400, "Unsupported field in demo request", "demo_invalid_request")
            return
        prompt = body.get("prompt")
        if "prompt" in body:
            if not isinstance(prompt, dict) or (
                "name" in prompt and prompt["name"] != session["prompt"]
            ):
                await reject(403, "Demo keys can use only their own prompt", "demo_forbidden")
                return
        header_prompt = headers.get("x-tomato-prompt")
        if header_prompt is not None and header_prompt.split("@", 1)[0] != session["prompt"]:
            await reject(403, "Demo keys can use only their own prompt", "demo_forbidden")
            return

        delivered = False

        async def replay() -> Message:
            nonlocal delivered
            if not delivered:
                delivered = True
                return {"type": "http.request", "body": bytes(raw), "more_body": False}
            return await receive()

        async def labeled(message: Message) -> None:
            if message["type"] == "http.response.start":
                out = MutableHeaders(scope=message)
                out["X-Tomato-Provider-Mode"] = "mock"
                out["Cache-Control"] = "no-store"
            await send(message)

        # A demo key never carries judge or admin privileges.
        inner = dict(scope)
        inner["headers"] = [
            (k, v) for k, v in scope.get("headers", [])
            if k.lower() not in {b"x-tomato-judge-token", b"x-tomato-admin-token"}
        ]
        mock_token = judge_mode.set(True)
        demo_token = demo.public_demo.set(True)
        try:
            await self.app(inner, replay, labeled)
        finally:
            demo.public_demo.reset(demo_token)
            judge_mode.reset(mock_token)
