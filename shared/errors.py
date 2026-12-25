"""OpenAI-shaped error bodies."""

from __future__ import annotations

from fastapi.responses import JSONResponse


def error_body(message: str, type_: str, code: str) -> dict[str, dict[str, str]]:
    return {"error": {"message": message, "type": type_, "code": code}}


def error_response(status: int, message: str, type_: str, code: str) -> JSONResponse:
    return JSONResponse(status_code=status, content=error_body(message, type_, code))
