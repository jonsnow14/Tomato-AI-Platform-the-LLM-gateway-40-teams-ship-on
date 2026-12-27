"""Private deterministic provider for authenticated verification requests."""

from __future__ import annotations

import json
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

USAGE = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}


class _Handler(BaseHTTPRequestHandler):
    """OpenAI-shaped mock. Schema sentinels choose the assistant text. Other calls return pong.

    Used by: the origin fixture. The four vendor base URLs point at this server.
    Changing this: hides a schema repair or a stream usage chunk from the origin checks.
    A hang is not scripted here. The hold check points one provider at a silent socket.
    Test: `uv run pytest tests/test_judge.py`.
    """

    def do_POST(self) -> None:
        """Answer one provider POST with SSE, a tool call, or a text completion.

        Used by: BaseHTTPRequestHandler when the mock accepts a POST.
        Changing this: returns the broken schema JSON to the client, or drops the usage object
        the stream check compares with the dashboard.
        Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json tests/test_judge.py::test_stream_and_tools`.
        """
        length = int(self.headers.get("Content-Length", "0"))
        raw = self.rfile.read(length) if length else b"{}"
        body = json.loads(raw)
        if body.get("stream"):
            payload = _sse(body)
            content_type = "text/event-stream"
        elif body.get("tools"):
            payload = json.dumps(_tool_response(body)).encode()
            content_type = "application/json"
        else:
            payload = json.dumps(_text_response(body)).encode()
            content_type = "application/json"
        self.send_response(200)
        self.send_header("Content-Type", content_type)
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        """Swallow the stdlib request log.

        Used by: BaseHTTPRequestHandler on each mock request.
        Changing this: fills pytest output. It does not change the response.
        Test: `uv run pytest tests/test_judge.py`.
        """
        return


def _joined(body: dict[str, object]) -> str:
    """Join message content strings so the mock can see the repair note.

    Used by: _answer. Tool-call argument strings are not included.
    Changing this: misses the repair note, so the mock keeps returning broken JSON.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json`.
    """
    parts: list[str] = []
    messages = body.get("messages")
    if not isinstance(messages, list):
        return ""
    for message in messages:
        if not isinstance(message, dict):
            continue
        content = message.get("content")
        if isinstance(content, str):
            parts.append(content)
    return "\n".join(parts)


def _answer(body: dict[str, object]) -> str:
    """Pick the assistant text. STILL_BAD stays invalid. A repair note returns valid JSON.

    Used by: _text_response. SCHEMA_BAD without the repair note returns the broken text.
    Changing this: makes the repair check pass without a second provider call.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json tests/test_judge.py::test_a_failed_schema_repair_adds_an_error`.
    """
    text = _joined(body)
    if "STILL_BAD" in text:
        return "not-json"
    if "did not match" in text:
        return '{"decision":"ok"}'
    if "SCHEMA_BAD" in text:
        return "not-json"
    return "pong"


def _text_response(body: dict[str, object]) -> dict[str, object]:
    """Build a non-stream completion. The model field echoes the outbound model id.

    Used by: _Handler.do_POST when the body is not a stream and has no tools.
    Changing this: hides the outbound model id from the chaos check, or drops usage.
    Test: `uv run pytest tests/test_judge.py::test_chaos_for_each_provider_and_a_pinned_model`.
    """
    return {
        "id": "chatcmpl-judge",
        "object": "chat.completion",
        "model": body.get("model"),
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": _answer(body)},
                "finish_reason": "stop",
            }
        ],
        "usage": USAGE,
    }


def _tool_response(body: dict[str, object]) -> dict[str, object]:
    """Return a refund-agent step for refund tools, otherwise the standard tool check."""
    tools = body.get("tools")
    refund = isinstance(tools, list) and any(
        isinstance(t, dict)
        and isinstance(t.get("function"), dict)
        and t["function"].get("name") == "get_order"
        for t in tools
    )
    if not refund:
        return _default_tool_response(body)
    messages = body.get("messages")
    results = [
        str(m.get("content") or "")
        for m in (messages if isinstance(messages, list) else [])
        if isinstance(m, dict) and m.get("role") == "tool"
    ]
    response = _default_tool_response(body)
    choice = response["choices"][0]  # type: ignore[index]
    if len(results) >= 2:
        choice["message"] = {"role": "assistant", "content": "Decision grounded in " + results[-1]}
        choice["finish_reason"] = "stop"
        return response
    call = choice["message"]["tool_calls"][0]
    call["id"] = f"call-refund-{len(results)}"
    joined = _joined(body)
    target_order = "9999" if ("9999" in joined or "ineligible" in joined.lower()) else "1001"
    if not results:
        call["function"] = {"name": "get_order", "arguments": json.dumps({"order_id": target_order})}
    else:
        try:
            order_info = json.loads(results[-1])
        except json.JSONDecodeError:
            order_info = {}
        if not order_info.get("refundable"):
            choice["message"] = {
                "role": "assistant",
                "content": "Order is not eligible for a refund based on " + results[-1],
            }
            choice["finish_reason"] = "stop"
            return response
        call["function"] = {
            "name": "issue_refund",
            "arguments": json.dumps({"order_id": str(order_info.get("order_id") or target_order), "reason": "customer asked"}),
        }
    return response


def _default_tool_response(body: dict[str, object]) -> dict[str, object]:
    """Build a non-stream tool call named get_weather.

    Used by: _Handler.do_POST when the body has tools and is not a stream.
    Changing this: drops the tool call the stream-and-tools check reads.
    Test: `uv run pytest tests/test_judge.py::test_stream_and_tools`.
    """
    return {
        "id": "chatcmpl-tool",
        "object": "chat.completion",
        "model": body.get("model"),
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "call_1",
                            "type": "function",
                            "function": {"name": "get_weather", "arguments": "{\"city\":\"Mumbai\"}"},
                        }
                    ],
                },
                "finish_reason": "tool_calls",
            }
        ],
        "usage": USAGE,
    }


def _sse(body: dict[str, object]) -> bytes:
    """Build a short SSE body whose last chunk carries USAGE and then data: [DONE].

    Used by: _Handler.do_POST when the outbound body sets stream.
    Changing this: removes the usage chunk the stream check compares with the dashboard.
    Test: `uv run pytest tests/test_judge.py::test_stream_and_tools tests/test_judge.py::test_streaming_usage_matches_the_provider`.
    """
    request_id = "chatcmpl-stream"
    model = body.get("model")
    delta = {
        "id": request_id,
        "model": model,
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": "pong"}}],
    }
    final = {
        "id": request_id,
        "model": model,
        "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}],
        "usage": USAGE,
    }
    return (
        f"data: {json.dumps(delta)}\n\n".encode()
        + f"data: {json.dumps(final)}\n\n".encode()
        + b"data: [DONE]\n\n"
    )


def main() -> None:
    """Serve the mock only inside the Compose network."""
    ThreadingHTTPServer(("0.0.0.0", 8092), _Handler).serve_forever()


if __name__ == "__main__":
    main()
