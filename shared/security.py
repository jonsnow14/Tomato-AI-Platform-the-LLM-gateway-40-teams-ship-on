"""Credential checks shared by the control plane and the gateway."""

from __future__ import annotations

import base64
import hmac
import os
from collections.abc import Mapping


def matches(supplied: str | None, expected: str) -> bool:
    """Compare credentials in constant time. An unset expected value never matches."""
    if not supplied or not expected:
        return False
    return hmac.compare_digest(supplied.encode("utf-8"), expected.encode("utf-8"))


def is_admin(headers: Mapping[str, str]) -> bool:
    """Accept the admin token in a dedicated header or as a browser Basic password."""
    expected = os.environ.get("TOMATO_ADMIN_TOKEN", "")
    from shared.judge_view import reserved_credential

    if reserved_credential(expected):
        return False
    if matches(headers.get("x-tomato-admin-token"), expected):
        return True
    authorization = headers.get("authorization", "")
    scheme, _, value = authorization.partition(" ")
    if scheme.lower() == "basic" and value:
        try:
            decoded = base64.b64decode(value, validate=True).decode("utf-8")
        except (ValueError, UnicodeDecodeError):
            return False
        user, sep, password = decoded.partition(":")
        return bool(sep) and user == "admin" and matches(password, expected)
    return False


def judge_enabled() -> bool:
    """Return whether the authenticated deterministic verification mode is configured."""
    return bool(os.environ.get("TOMATO_JUDGE_TOKEN", ""))


def is_judge(headers: Mapping[str, str]) -> bool:
    """Check the separate credential used for deterministic verification requests."""
    expected = os.environ.get("TOMATO_JUDGE_TOKEN", "")
    from shared.judge_view import reserved_credential

    if reserved_credential(expected):
        return False
    return matches(headers.get("x-tomato-judge-token"), expected)


def protection_required() -> bool:
    """Require admin authentication when configured or when running on a public VM."""
    return bool(
        os.environ.get("TOMATO_ADMIN_TOKEN", "")
        or os.environ.get("VM_PUBLIC_IP", "")
        or os.environ.get("TOMATO_REQUIRE_ADMIN", "0").lower() in {"1", "true", "yes", "on"}
    )
