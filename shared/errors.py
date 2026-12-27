"""OpenAI-shaped error bodies."""

from __future__ import annotations

from fastapi.responses import JSONResponse


def error_body(message: str, type_: str, code: str) -> dict[str, dict[str, str]]:
    """Build the OpenAI error envelope with message, type, and code under an error key.

    Used by: error_response in this module. Callers that need a response use error_response
    rather than this dict.
    Changing this: renames or drops error.message, error.type, or error.code. Clients and the contract
    tests read those three fields.
    Test: `uv run pytest tests/test_gateway_contract.py tests/test_routing.py::test_other_4xx_is_final_and_does_not_count`.
    """
    return {"error": {"message": message, "type": type_, "code": code}}


def error_response(
    status: int,
    message: str,
    type_: str,
    code: str,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    """Return a JSONResponse whose body is error_body at the given HTTP status.

    Used by: gateway.chat for validation failures, auth failures, a blocked topic, RPM and budget
    429s, a non-JSON provider body, and the final 503s. RPM 429s pass a Retry-After header.
    Changing this: changes the status or the body of every gateway error that goes through this helper.
    The eval hook's team_create_failed body is built separately.
    Test: `uv run pytest tests/test_gateway_contract.py::test_missing_and_unknown_keys_are_rejected tests/test_budgets.py::test_tiny_rpm_and_budget_return_429`.
    """
    return JSONResponse(status_code=status, content=error_body(message, type_, code), headers=headers)
