"""stdio MCP server with one tool, top_spend(day)."""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

import psycopg

PROTOCOL = "2024-11-05"
_content_length_framing = False


def top_team(day: str) -> str:
    """Return the team with the highest trace spend on a UTC day, or a no-spend line.

    Used by: handle, for tools/call top_spend. The day is YYYY-MM-DD.
    Changing this: sums a different column, counts an error row, or includes the next UTC day.
    Only status success counts. A tie breaks by team name. Failed parses raise ValueError.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    if day == "yesterday":
        day = (datetime.now(timezone.utc) - timedelta(days=1)).strftime("%Y-%m-%d")
    if len(day) != 10 or day[4] != "-" or day[7] != "-":
        raise ValueError("day must be YYYY-MM-DD")
    try:
        start = datetime.strptime(day, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    except ValueError as exc:
        raise ValueError("day must be YYYY-MM-DD") from exc
    if start.strftime("%Y-%m-%d") != day:
        raise ValueError("day must be YYYY-MM-DD")
    end = start + timedelta(days=1)
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        row = conn.execute(
            """
            SELECT t.id::text, t.name, COALESCE(SUM(tr.inr), 0)
            FROM traces tr
            JOIN teams t ON t.id = tr.team_id
            WHERE tr.status = 'success'
              AND tr.created_at >= %s AND tr.created_at < %s
            GROUP BY t.id, t.name
            ORDER BY SUM(tr.inr) DESC, t.name ASC
            LIMIT 1
            """,
            (start, end),
        ).fetchone()
    if row is None:
        return f"no spend on {day}"
    spent = row[2] if isinstance(row[2], Decimal) else Decimal(str(row[2]))
    shown = format(spent, "f")
    if "." in shown:
        shown = shown.rstrip("0").rstrip(".")
    return f"team {row[1]} ({row[0]}) spent {shown or '0'} INR on {day}"


def handle(message: dict[str, Any]) -> dict[str, Any] | None:
    """Answer one MCP JSON-RPC message. A notification returns None.

    Used by: serve. initialize, tools/list, and tools/call are the supported methods.
    Changing this: advertises a second tool, or answers a notification with a response.
    top_spend is the only tool. An unknown method is a JSON-RPC error.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    method = message.get("method")
    if "id" not in message:
        return None
    request_id = message.get("id")
    if method == "initialize":
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "protocolVersion": PROTOCOL,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "tomato-spend", "version": "0.0.0"},
            },
        }
    if method == "ping":
        return {"jsonrpc": "2.0", "id": request_id, "result": {}}
    if method == "tools/list":
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {
                "tools": [
                    {
                        "name": "top_spend",
                        "description": "Which team spent the most on this UTC day.",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"day": {"type": "string", "description": "YYYY-MM-DD or yesterday (UTC)"}},
                            "required": ["day"],
                        },
                    }
                ]
            },
        }
    if method == "tools/call":
        params = message.get("params")
        if not isinstance(params, dict):
            params = {}
        name = params.get("name")
        arguments = params.get("arguments")
        if not isinstance(arguments, dict):
            arguments = {}
        if name != "top_spend":
            return _error(request_id, -32602, "unknown tool")
        try:
            text = top_team(str(arguments.get("day") or ""))
            is_error = False
        except ValueError as exc:
            text = str(exc)
            is_error = True
        except (psycopg.Error, KeyError):
            text = "spend data is unavailable"
            is_error = True
        return {
            "jsonrpc": "2.0",
            "id": request_id,
            "result": {"content": [{"type": "text", "text": text}], "isError": is_error},
        }
    return _error(request_id, -32601, "method not found")


def _error(request_id: object, code: int, message: str) -> dict[str, Any]:
    """Return a JSON-RPC error response.

    Used by: handle, for an unknown method or an unknown tool.
    Changing this: turns a bad call into a successful empty result.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    return {"jsonrpc": "2.0", "id": request_id, "error": {"code": code, "message": message}}


def _read_message() -> dict[str, Any] | None:
    """Read one Content-Length frame or one JSON line from stdin.

    Used by: serve. EOF returns None.
    Changing this: accepts a partial frame, or ignores the MCP header framing.
    A line that starts with { is one JSON object. Any other byte starts a header block.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    global _content_length_framing
    first = sys.stdin.buffer.read(1)
    while first in (b" ", b"\t", b"\r", b"\n"):
        first = sys.stdin.buffer.read(1)
    if not first:
        return None
    _content_length_framing = first != b"{"
    if first == b"{":
        rest = sys.stdin.buffer.readline()
        loaded = json.loads(first + rest)
        return loaded if isinstance(loaded, dict) else None
    header = first
    while b"\r\n\r\n" not in header:
        chunk = sys.stdin.buffer.read(1)
        if not chunk:
            return None
        header += chunk
        if len(header) > 4096:
            return None
    length = 0
    for line in header.decode("ascii", errors="replace").split("\r\n"):
        if line.lower().startswith("content-length:"):
            length = int(line.split(":", 1)[1].strip())
    if length <= 0:
        return None
    raw = sys.stdin.buffer.read(length)
    loaded = json.loads(raw)
    return loaded if isinstance(loaded, dict) else None


def _write_message(payload: dict[str, Any]) -> None:
    """Write one Content-Length frame to stdout.

    Used by: serve, for every response that is not a notification.
    Changing this: writes a bare line that a header-framed client cannot read.
    The payload is not logged.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    raw = json.dumps(payload, separators=(",", ":")).encode()
    if _content_length_framing:
        sys.stdout.buffer.write(f"Content-Length: {len(raw)}\r\n\r\n".encode() + raw)
    else:
        # Standard MCP stdio messages are delimited by newlines.
        sys.stdout.buffer.write(raw + b"\n")
    sys.stdout.buffer.flush()


def serve() -> None:
    """Read MCP messages until stdin closes.

    Used by: python -m mcp_spend.
    Changing this: exits after one call, or writes a response for a notification.
    The process is not a Compose service.
    Test: `uv run pytest tests/test_spend.py::test_top_spend_returns_the_highest_team`.
    """
    while True:
        try:
            message = _read_message()
        except json.JSONDecodeError:
            continue
        if message is None:
            return
        response = handle(message)
        if response is not None:
            _write_message(response)
