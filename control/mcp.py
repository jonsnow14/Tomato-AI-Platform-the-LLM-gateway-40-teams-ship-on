"""Authenticated HTTP transport for the spend MCP server.

Exposes the same JSON-RPC 2.0 MCP protocol as ``python -m mcp_spend`` over
authenticated HTTPS at ``POST /mcp`` and ``POST /api/eval/mcp``.
"""

from __future__ import annotations

import asyncio
import json
import logging
from typing import Any

from fastapi import APIRouter, Request, Response
from fastapi.responses import JSONResponse

from mcp_spend.server import handle

log = logging.getLogger("control.mcp")

router = APIRouter()

_MAX_BODY_BYTES = 16 * 1024


def _sanitize_response(payload: dict[str, Any]) -> dict[str, Any]:
    """Redact dynamic tool output text when served through the read-only judge view."""
    from shared.judge_view import clean_text, viewer_active

    if not viewer_active():
        return payload
    result = payload.get("result")
    if isinstance(result, dict) and isinstance(result.get("content"), list):
        copied = dict(payload)
        copied_result = dict(result)
        copied_result["content"] = [
            {**item, "text": clean_text(item["text"])}
            if isinstance(item, dict) and isinstance(item.get("text"), str)
            else item
            for item in result["content"]
        ]
        copied["result"] = copied_result
        return copied
    return payload


async def _handle_mcp(request: Request) -> Response:
    raw = await request.body()
    if len(raw) > _MAX_BODY_BYTES:
        return JSONResponse(
            {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "request body too large"},
            },
            status_code=413,
            headers={"Cache-Control": "no-store"},
        )
    try:
        message = json.loads(raw)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return JSONResponse(
            {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32700, "message": "parse error"},
            },
            status_code=400,
            headers={"Cache-Control": "no-store"},
        )
    if not isinstance(message, dict):
        return JSONResponse(
            {
                "jsonrpc": "2.0",
                "id": None,
                "error": {"code": -32600, "message": "invalid request"},
            },
            status_code=400,
            headers={"Cache-Control": "no-store"},
        )
    response = await asyncio.to_thread(handle, message)
    if response is None:
        return Response(status_code=202, media_type="application/json", headers={"Cache-Control": "no-store"})
    return JSONResponse(
        _sanitize_response(response),
        status_code=200,
        headers={"Cache-Control": "no-store"},
    )


@router.post("/mcp")
async def mcp_endpoint(request: Request) -> Response:
    """POST /mcp: authenticated JSON-RPC 2.0 MCP endpoint for top_spend."""
    return await _handle_mcp(request)


@router.post("/api/eval/mcp")
async def eval_mcp_endpoint(request: Request) -> Response:
    """POST /api/eval/mcp: alias under /api/eval/* for deployments forwarding that prefix."""
    return await _handle_mcp(request)
