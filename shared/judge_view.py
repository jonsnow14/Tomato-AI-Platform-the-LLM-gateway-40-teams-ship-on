"""Separate, publishable browser login for read-only judge access."""

from __future__ import annotations

import base64
import os
import re
from contextvars import ContextVar
from typing import Any
from urllib.parse import unquote, unquote_plus, urlsplit

from starlette.responses import JSONResponse
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from shared.redact import redact_text
from shared.security import matches

PUBLIC_VIEW_PASSWORD = "tomato-public-judge-view"
VIEW_USERNAME = "judge"
_viewer: ContextVar[bool] = ContextVar("tomato_judge_view", default=False)
_MARKER = "tomato.judge_view"
_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_SECRET_ENV = re.compile(r"TOKEN|SECRET|PASSWORD|PASSWD|API_KEY|APIKEY|PRIVATE_KEY|CREDENTIAL", re.I)
_SENSITIVE_FIELD = re.compile(
    r"token|secret|password|passwd|api[_ -]?key|authorization|credential|private[_ -]?key|"
    r"key[_ -]?hash|cookie|e[_ -]?mail|phone|address|customer|aadhaar|ssn|first[_ -]?name|"
    r"last[_ -]?name|full[_ -]?name|database[_ -]?url|redis[_ -]?url",
    re.I,
)
_METRIC_FIELDS = {"prompt_tokens", "completion_tokens", "budget_tokens"}
_ID_FIELDS = {"id", "team_id", "request_id"}
_MONEY_FIELDS = {"budget_inr", "inr", "total_inr"}

_CONTROL_READS = (
    re.compile(r"/admin"),
    re.compile(r"/admin/prompts"),
    re.compile(r"/admin/teams/[0-9a-fA-F-]{36}"),
    re.compile(r"/dashboard"),
    re.compile(r"/api/prompts/[A-Za-z][A-Za-z0-9_-]{0,63}"),
    re.compile(r"/api/eval/runs/[0-9a-fA-F-]{36}"),
)
_HEALTH = {"/healthz", "/readyz"}
_CONTROL_MCP = {"/mcp", "/api/eval/mcp"}


def viewer_active() -> bool:
    return _viewer.get()


def _known_secrets() -> list[str]:
    found: set[str] = set()
    for name, value in os.environ.items():
        if not value or name == "TOMATO_JUDGE_VIEW_PASSWORD":
            continue
        if _SECRET_ENV.search(name):
            found.add(value)
        if "://" in value:
            try:
                parsed = urlsplit(value)
                if parsed.password:
                    found.add(value)
                    found.add(parsed.password)
                    found.add(unquote(parsed.password))
            except ValueError:
                pass
    return sorted((value for value in found if value), key=len, reverse=True)


def reserved_credential(value: str | None) -> bool:
    """The public viewer credential must never grant another role."""
    if not value:
        return False
    configured = os.environ.get("TOMATO_JUDGE_VIEW_PASSWORD", "")
    return matches(value, PUBLIC_VIEW_PASSWORD) or matches(value, configured)


def view_password() -> str:
    """Return the enabled viewer password, or empty when disabled or misconfigured."""
    configured = os.environ.get("TOMATO_JUDGE_VIEW_PASSWORD", PUBLIC_VIEW_PASSWORD)
    if len(configured) < 8:
        return ""
    if any(matches(configured, secret) for secret in _known_secrets()):
        return ""
    return configured


def _basic(value: str) -> tuple[str, str] | None:
    parts = value.split(None, 1)
    if len(parts) != 2 or parts[0].lower() != "basic":
        return None
    try:
        decoded = base64.b64decode(parts[1].strip(), validate=True).decode("utf-8")
    except (ValueError, UnicodeDecodeError):
        return None
    user, sep, password = decoded.partition(":")
    return (user, password) if sep else None


def _credentials(scope: Scope) -> tuple[bool, bool]:
    """Detect viewer requests, including attempts to reuse the credential in other headers."""
    candidates = {PUBLIC_VIEW_PASSWORD}
    configured = os.environ.get("TOMATO_JUDGE_VIEW_PASSWORD", "")
    if configured:
        candidates.add(configured)
    detected = False
    authorization: list[str] = []
    other_auth = False
    for raw_name, raw_value in scope.get("headers", []):
        name = raw_name.decode("latin-1").lower()
        value = raw_value.decode("latin-1")
        if name == "authorization":
            authorization.append(value)
            basic = _basic(value)
            if basic is not None:
                if basic[0].lower() == VIEW_USERNAME:
                    detected = True
                if any(candidate in basic[1] for candidate in candidates):
                    detected = True
        if name in {"x-tomato-admin-token", "x-tomato-judge-token"}:
            other_auth = True
        if any(candidate in value for candidate in candidates):
            detected = True
    query = scope.get("query_string", b"").decode("latin-1")
    if any(candidate in query or candidate in unquote_plus(query) for candidate in candidates):
        detected = True
    expected = view_password()
    valid = False
    if expected and len(authorization) == 1 and not other_auth:
        basic = _basic(authorization[0])
        valid = basic is not None and basic[0] == VIEW_USERNAME and matches(basic[1], expected)
    return detected, valid


_PRIVATE_KEY = re.compile(
    r"-----BEGIN [^-]*PRIVATE KEY-----[\s\S]*?(?:-----END [^-]*PRIVATE KEY-----|$)"
)
_CONNECTION = re.compile(
    r"(?i)\b(?:postgres(?:ql)?|rediss?|mysql|mongodb(?:\+srv)?)://[^\s<>\"']+"
    r"|\b[a-z][a-z0-9+.-]*://[^\s/@<>]+@[^\s<>\"']+"
)
_AUTH_VALUE = re.compile(r"(?i)\b(?:bearer|basic)\s+[A-Za-z0-9._~+/=-]+")
_ASSIGNMENT = re.compile(
    r"""(?ix)
    (?P<label>
      (?:[a-z0-9]+[_-])*
      (?:api[_ -]?key|apikey|access[_ -]?token|auth[_ -]?token|token|secret|
         password|passwd|authorization|credentials?|key[_ -]?hash|private[_ -]?key|
         cookie|signature)
      ["']?
    )
    \s*[:=]\s*
    (?:"(?:\\.|[^"\\])*"|'(?:\\.|[^'\\])*'|[^\r\n,;}]+)
    """
)
_QUERY_SECRET = re.compile(
    r"(?i)([?&](?:key|api_key|apikey|token|access_token|secret|password|sig|signature)=)[^&#\s]+"
)
_PERSONAL_FIELD = re.compile(
    r"(?i)\b(?:customer[_ -]?name|full[_ -]?name|first[_ -]?name|last[_ -]?name|"
    r"address|phone|mobile|email|ssn|aadhaar)\b[\"']?\s*[:=]\s*[^\r\n,;}]+"
)
_PATTERNS = (
    re.compile(r"\b(?:tomato_|tomatodemo_)[A-Za-z0-9_-]{8,}"),
    re.compile(r"\b(?:sk-|gsk_|xai-|AIza|ghp_|gho_|github_pat_|AKIA)[A-Za-z0-9_-]{8,}"),
    re.compile(r"\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"),
    re.compile(r"(?<![A-Za-z0-9_-])[A-Za-z0-9_-]{32,}(?![A-Za-z0-9_-])"),
)
_PERSONAL_PATTERNS = (
    re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}"),
    re.compile(r"(?<!\w)\+\d[\d ().-]{6,}\d(?!\w)"),
    re.compile(r"(?<!\d)(?:\d[ -]?){12,18}\d(?!\d)"),
    re.compile(r"(?<!\d)(?:\d{4}[ -]\d{4}[ -]\d{4}|\d{5}[ -]\d{5})(?!\d)"),
    re.compile(r"(?<!\d)\(?\d{3}\)?[ .-]\d{3}[ .-]\d{4}(?!\d)"),
    re.compile(r"(?<!\d)\d{10,19}(?!\d)"),
    re.compile(r"\b[A-Za-z]{5}[0-9]{4}[A-Za-z]\b"),
)


def clean_text(text: str) -> str:
    for secret in _known_secrets():
        if len(secret) >= 4:
            text = text.replace(secret, "[REDACTED]")
        elif text == secret:
            text = "[REDACTED]"
    text = _PRIVATE_KEY.sub("[REDACTED]", text)
    text = _CONNECTION.sub("[REDACTED]", text)
    text = _AUTH_VALUE.sub("[REDACTED]", text)
    text = _QUERY_SECRET.sub(lambda m: m.group(1) + "[REDACTED]", text)
    text = _ASSIGNMENT.sub(lambda m: m.group("label") + "=[REDACTED]", text)
    text = _PERSONAL_FIELD.sub("[PERSONAL DATA]", text)

    def clean_part(part: str) -> str:
        for pattern in _PATTERNS:
            part = pattern.sub("[REDACTED]", part)
        part, _ = redact_text(part)
        for pattern in _PERSONAL_PATTERNS:
            part = pattern.sub("[PERSONAL DATA]", part)
        return part

    output: list[str] = []
    end = 0
    for match in _UUID.finditer(text):
        output.append(clean_part(text[end:match.start()]))
        output.append(match.group(0))
        end = match.end()
    output.append(clean_part(text[end:]))
    return "".join(output)


def sanitize(value: Any, field: str = "") -> Any:
    """Redact a copy of data before rendering it for the public judge view."""
    if field in _METRIC_FIELDS and isinstance(value, (int, float)):
        return value
    if field and _SENSITIVE_FIELD.search(field) and field not in _METRIC_FIELDS:
        return "[REDACTED]"
    if isinstance(value, dict):
        return {clean_text(str(key)): sanitize(item, str(key)) for key, item in value.items()}
    if isinstance(value, (list, tuple)):
        return [sanitize(item) for item in value]
    if isinstance(value, str):
        if field in _ID_FIELDS and _UUID.fullmatch(value):
            # Still remove a configured secret if it happens to be stored as an identifier.
            if any(value == secret for secret in _known_secrets()):
                return "[REDACTED]"
            return value
        if field in _MONEY_FIELDS and re.fullmatch(r"-?\d+(?:\.\d+)?", value):
            return value
        return clean_text(value)
    return value


def _error(status: int, message: str, code: str, challenge: bool = False) -> JSONResponse:
    headers = {"Cache-Control": "no-store, private", "Vary": "Authorization"}
    if challenge:
        headers["WWW-Authenticate"] = 'Basic realm="Tomato admin", charset="UTF-8"'
    return JSONResponse(
        {"error": {"message": message, "type": "invalid_request_error", "code": code}},
        status_code=status,
        headers=headers,
    )


class JudgeViewSecurity:
    """Default-deny boundary for the read-only judge account."""

    def __init__(self, app: ASGIApp, service: str = "control") -> None:
        self.app = app
        self.service = service

    def _allowed(self, scope: Scope) -> bool:
        method = scope.get("method")
        path = scope.get("path", "")
        if method == "POST" and self.service == "control" and path in _CONTROL_MCP:
            return True
        if method != "GET":
            return False
        if path in _HEALTH:
            return True
        if self.service != "control":
            return False
        return any(pattern.fullmatch(path) for pattern in _CONTROL_READS)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] not in {"http", "websocket"}:
            await self.app(scope, receive, send)
            return
        detected, valid = _credentials(scope)
        if not detected and not scope.get(_MARKER):
            await self.app(scope, receive, send)
            return
        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 1008})
            return
        if not valid:
            await _error(401, "Invalid or disabled read-only judge login", "judge_view_required", True)(
                scope, receive, send
            )
            return
        if not self._allowed(scope):
            await _error(403, "The judge account has read-only access", "judge_view_read_only")(
                scope, receive, send
            )
            return
        if scope.get(_MARKER):
            await self.app(scope, receive, send)
            return

        start: Message | None = None
        chunks: list[bytes] = []

        async def capture(message: Message) -> None:
            nonlocal start
            if message["type"] == "http.response.start":
                start = message
            elif message["type"] == "http.response.body":
                chunks.append(message.get("body", b""))

        forwarded = dict(scope)
        forwarded[_MARKER] = True
        token = _viewer.set(True)
        try:
            await self.app(forwarded, receive, capture)
        except Exception:
            await _error(500, "Could not load the read-only view", "judge_view_error")(
                scope, receive, send
            )
            return
        finally:
            _viewer.reset(token)

        if start is None:
            await _error(500, "Could not load the read-only view", "judge_view_error")(
                scope, receive, send
            )
            return
        headers = list(start.get("headers", []))
        content_type = next(
            (v.decode("latin-1").lower() for k, v in headers if k.lower() == b"content-type"), ""
        )
        if not (content_type.startswith("text/html") or content_type.startswith("application/json")):
            await _error(403, "Response unavailable to the judge account", "judge_view_read_only")(
                scope, receive, send
            )
            return
        removed = {
            b"set-cookie", b"cache-control", b"cdn-cache-control",
            b"vercel-cdn-cache-control", b"vary", b"content-length", b"etag",
            b"content-security-policy", b"referrer-policy", b"x-content-type-options",
        }
        headers = [(k, v) for k, v in headers if k.lower() not in removed]
        body = b"".join(chunks)
        headers.extend([
            (b"cache-control", b"no-store, private"),
            (b"cdn-cache-control", b"no-store"),
            (b"vercel-cdn-cache-control", b"no-store"),
            (b"vary", b"Authorization"),
            (b"x-content-type-options", b"nosniff"),
            (b"referrer-policy", b"no-referrer"),
            (b"content-security-policy",
             b"default-src 'none'; style-src 'unsafe-inline'; frame-ancestors 'none'; "
             b"base-uri 'none'; form-action 'none'"),
            (b"content-length", str(len(body)).encode("ascii")),
        ])
        await send({**start, "headers": headers})
        await send({"type": "http.response.body", "body": body})
