"""Phase 8: the refund agent, its token map, and traces through the gateway."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import uuid
from collections.abc import Iterator
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, urlunparse

import psycopg
import pytest
from fastapi.testclient import TestClient
from psycopg import sql
from redis.asyncio import Redis

from agent.app import app as agent_app
from agent.loop import AGENT_KEY, AGENT_NAME, gateway_headers
from agent.orders import (
    SEED_EMAIL,
    SEED_ID,
    SEED_PHONE,
    get_order,
    get_refund_policy,
    issue_refund,
    search_orders,
)
from agent.tokens import SpanBook, substitute, tokenize_text
from control.app import app as control_app
from shared.auth import snapshot_redis_key
from shared.breaker import breaker_key
from shared.keys import hash_key
from shared.migrate import apply_migrations
from worker.consumer import consume_available as worker_consume

USAGE = {"prompt_tokens": 11, "completion_tokens": 2, "total_tokens": 13}
PROVIDERS = ("xai", "groq", "sarvam", "openai")
_SEEN_LOCK = threading.Lock()


class _Handler(BaseHTTPRequestHandler):
    """Script tool calls, then a final answer that quotes the last tool result.

    Used by: the mock_provider fixture. The refund tests read the recorded bodies.
    Changing this: skips get_order or search_orders, so the decision is not grounded
    in the mock row. A phone token must search, and a refund must write the row.
    Test: `uv run pytest tests/test_agent.py`.
    """

    seen: list[dict[str, object]] = []

    def do_POST(self) -> None:
        """Record the outbound body and return the next scripted completion.

        Used by: BaseHTTPRequestHandler.
        Changing this: hides the tokenized user message or skips issue_refund. The
        recorded body is what the gateway sent to the provider.
        Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
        """
        length = int(self.headers.get("Content-Length", "0"))
        body = json.loads(self.rfile.read(length) or b"{}")
        with _SEEN_LOCK:
            self.seen.append(
                {"authorization": self.headers.get("Authorization", ""), "body": body}
            )
        payload = json.dumps(_scripted(body)).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, format: str, *args: object) -> None:
        """Swallow the stdlib server request log.

        Used by: BaseHTTPRequestHandler.
        Changing this: fills pytest output. It does not change the response.
        Test: `uv run pytest tests/test_agent.py`.
        """
        return


def _user_text(body: dict[str, object]) -> str:
    """Return the last user message content, or an empty string.

    Used by: _scripted, to choose search, get_order, or issue_refund.
    Changing this: treats a phone search as a refund, or the reverse.
    Test: `uv run pytest tests/test_agent.py`.
    """
    messages = body.get("messages")
    if not isinstance(messages, list):
        return ""
    found = ""
    for message in messages:
        if isinstance(message, dict) and message.get("role") == "user":
            found = str(message.get("content") or "")
    return found


def _tool_count(body: dict[str, object]) -> int:
    """Count tool-role messages already in the provider body.

    Used by: _scripted. Zero means the model has not run a tool yet.
    Changing this: repeats the same tool call until the agent hits its round limit.
    Test: `uv run pytest tests/test_agent.py`.
    """
    messages = body.get("messages")
    if not isinstance(messages, list):
        return 0
    return sum(
        1 for message in messages if isinstance(message, dict) and message.get("role") == "tool"
    )


def _last_tool(body: dict[str, object]) -> str:
    """Return the last tool message content, which is the public order JSON.

    Used by: _scripted when it writes the final decision.
    Changing this: makes the decision ignore the mock row.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    messages = body.get("messages")
    if not isinstance(messages, list):
        return ""
    found = ""
    for message in messages:
        if isinstance(message, dict) and message.get("role") == "tool":
            found = str(message.get("content") or "")
    return found


def _tool_payload(model: str, name: str, arguments: dict[str, str], call_id: str) -> dict[str, object]:
    """Build a non-streaming tool-call completion with the shared usage object.

    Used by: _scripted for get_order, search_orders, and issue_refund.
    Changing this: drops the tool name or the usage, so the trace tokens are zero.
    Test: `uv run pytest tests/test_agent.py`.
    """
    return {
        "id": "chatcmpl-agent",
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": call_id,
                            "type": "function",
                            "function": {"name": name, "arguments": json.dumps(arguments)},
                        }
                    ],
                },
                "finish_reason": "tool_calls",
            }
        ],
        "usage": USAGE,
    }


def _text_payload(model: str, text: str) -> dict[str, object]:
    """Build a non-streaming assistant message with the shared usage object.

    Used by: _scripted for the final decision.
    Changing this: returns another tool call and the agent never finishes.
    Test: `uv run pytest tests/test_agent.py`.
    """
    return {
        "id": "chatcmpl-agent",
        "model": model,
        "choices": [
            {
                "index": 0,
                "message": {"role": "assistant", "content": text},
                "finish_reason": "stop",
            }
        ],
        "usage": USAGE,
    }


def _scripted(body: dict[str, object]) -> dict[str, object]:
    """Choose the next completion from the user text and how many tools have already run.

    Used by: _Handler.do_POST. A phone token searches. A refund reads the order, then
    writes it. The final text quotes the last tool result.
    Changing this: approves a refund without the row, or searches with a raw phone.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    model = str(body.get("model") or "")
    user = _user_text(body)
    done = _tool_count(body)
    if done == 0 and "[PHONE_1]" in user:
        return _tool_payload(model, "search_orders", {"phone": "[PHONE_1]"}, "call-search")
    if done == 0:
        return _tool_payload(model, "get_order", {"order_id": SEED_ID}, "call-get")
    if done == 1 and "refund" in user.lower():
        return _tool_payload(
            model,
            "issue_refund",
            {"order_id": SEED_ID, "reason": "customer asked"},
            "call-refund",
        )
    return _text_payload(model, "Decision grounded in " + _last_tool(body))


def _with_database(url: str, name: str) -> str:
    """Replace the database name in a Postgres URL and keep the rest of the URL.

    Used by: the database_url fixture.
    Changing this: points CREATE or DROP at the wrong database.
    Test: `uv run pytest tests/test_agent.py`.
    """
    parsed = urlparse(url)
    return urlunparse(parsed._replace(path="/" + name))


def _routing_keys() -> list[str]:
    """List quality:rank and the breaker and latency keys this file may delete.

    Used by: _clear_routing. quality:rank is deleted so a later gateway test still prefers xAI.
    Changing this: leaves a rank or an open breaker for the next file.
    Test: `uv run pytest tests/test_agent.py`.
    """
    keys = ["quality:rank"]
    for name in PROVIDERS:
        keys.extend(
            [
                breaker_key(name),
                f"breaker:{name}:events",
                f"breaker:{name}:probe",
                f"latency:{name}",
            ]
        )
    return keys


def _clear_routing() -> None:
    """Delete routing keys and the refund agent key. Do not flush Redis.

    Used by: the stack fixture, before the test and again in teardown.
    Changing this: lets an open breaker skip xAI, or leaves the agent plaintext key set.
    Test: `uv run pytest tests/test_agent.py`.
    """

    async def clear() -> None:
        """Delete the routing keys, the agent key, and that key's snapshot.

        Used by: _clear_routing.
        Changing this: deletes an unrelated team snapshot, or leaves breaker state behind.
        Test: `uv run pytest tests/test_agent.py`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            keys = _routing_keys()
            plaintext = await client.get(AGENT_KEY)
            if isinstance(plaintext, str) and plaintext:
                keys.append(AGENT_KEY)
                keys.append(snapshot_redis_key(hash_key(plaintext)))
            await client.delete(*keys)
        finally:
            await client.aclose()

    asyncio.run(clear())


@pytest.fixture()
def database_url() -> Iterator[str]:
    """Create tomato_p8_<id>, apply migrations, and drop the database afterwards.

    Used by: the stack fixture.
    Changing this: runs refund tests against the shared tomato database.
    Test: `uv run pytest tests/test_agent.py`.
    """
    base = os.environ.get("DATABASE_URL", "")
    if not base or not os.environ.get("REDIS_URL"):
        pytest.skip("DATABASE_URL and REDIS_URL are required")
    name = "tomato_p8_" + uuid.uuid4().hex[:12]
    admin = _with_database(base, "postgres")
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    url = _with_database(base, name)
    apply_migrations(url)
    try:
        yield url
    finally:
        with psycopg.connect(admin, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture()
def mock_provider() -> Iterator[str]:
    """Start the mock provider and yield its /v1 base URL.

    Used by: the stack fixture.
    Changing this: leaves a refund test calling a real vendor.
    Test: `uv run pytest tests/test_agent.py`.
    """
    _Handler.seen = []
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    base = f"http://127.0.0.1:{server.server_address[1]}/v1"
    try:
        yield base
    finally:
        server.shutdown()
        thread.join(timeout=2)


@pytest.fixture()
def stack(database_url: str, mock_provider: str, monkeypatch: pytest.MonkeyPatch) -> Iterator[str]:
    """Point the throwaway database and every vendor at the mock. Clear ranks on the way out.

    Used by: the refund HTTP tests and the tool tests.
    Changing this: lets a test hit a real provider or leave breaker state for a later file.
    The trace stream is private so a live worker does not insert these rows.
    Test: `uv run pytest tests/test_agent.py`.
    """
    monkeypatch.setenv("DATABASE_URL", database_url)
    monkeypatch.setenv("USD_INR", "84")
    monkeypatch.setenv("PROVIDER_TIMEOUT_S", "60")
    monkeypatch.setenv("TRACE_STREAM", "traces-test-" + uuid.uuid4().hex)
    monkeypatch.delenv("GATEWAY_URL", raising=False)
    for name in ("XAI", "GROQ", "SARVAM", "OPENAI"):
        monkeypatch.setenv(f"{name}_API_KEY", f"vendor-{name.lower()}")
        monkeypatch.setenv(f"{name}_BASE_URL", mock_provider)
    _clear_routing()
    try:
        yield database_url
    finally:
        _clear_routing()


def test_tokens_are_numbered_and_a_phone_is_reused() -> None:
    """Assert each sensitive class gets a numbered token and the same phone keeps [PHONE_1].

    Used by: pytest. Production code does not call it.
    Changing this: lets a second copy of the same phone mint [PHONE_2], so search_orders
    substitutes the wrong token. The book text must not contain the raw phone.
    Test: `uv run pytest tests/test_agent.py::test_tokens_are_numbered_and_a_phone_is_reused`.
    """
    book = SpanBook()
    text = "call +91 9876543210 about asha.rao@example.com PAN ABCDE1234F aadhaar 2345 6789 0123"
    tokenized = tokenize_text(text, book)
    assert tokenized == (
        "call [PHONE_1] about [EMAIL_1] PAN [PAN_1] aadhaar [AADHAAR_1]"
    )
    assert SEED_PHONE not in tokenized
    assert substitute("[PHONE_1]", book) == "+91 9876543210"
    assert tokenized == "call [PHONE_1] about [EMAIL_1] PAN [PAN_1] aadhaar [AADHAAR_1]"
    assert "9876543210" not in repr(book)
    again = tokenize_text("9876543210 and 9876543210", SpanBook())
    assert again == "[PHONE_1] and [PHONE_1]"


def test_an_existing_phone_token_is_not_reused() -> None:
    """Assert a literal [PHONE_1] stays, and a real phone in the same string becomes [PHONE_2].

    Used by: pytest. Production code does not call it.
    Changing this: overwrites the literal token with a new phone.
    Test: `uv run pytest tests/test_agent.py::test_an_existing_phone_token_is_not_reused`.
    """
    book = SpanBook()
    tokenized = tokenize_text("[PHONE_1] 9876543210", book)
    assert tokenized == "[PHONE_1] [PHONE_2]"
    assert "[PHONE_1]" not in book.values
    assert book.values["[PHONE_2]"] == "9876543210"


def test_a_grouped_aadhaar_is_not_a_phone() -> None:
    """Assert a 12-digit group is one Aadhaar token and not a phone token.

    Used by: pytest. Production code does not call it.
    Changing this: lets the phone pattern consume part of an Aadhaar.
    Test: `uv run pytest tests/test_agent.py::test_a_grouped_aadhaar_is_not_a_phone`.
    """
    book = SpanBook()
    assert tokenize_text("id 2345 6789 0123 end", book) == "id [AADHAAR_1] end"
    assert "phone" not in book.counts


def test_gateway_headers_use_the_team_key_only() -> None:
    """Assert the agent sends a bearer team key and no vendor header.

    Used by: pytest. Production code does not call it.
    Changing this: lets the agent present a vendor key to the gateway.
    Test: `uv run pytest tests/test_agent.py::test_gateway_headers_use_the_team_key_only`.
    """
    headers = gateway_headers("tomato_test")
    assert headers == {"Authorization": "Bearer tomato_test"}
    assert "XAI_API_KEY" not in headers
    assert "vendor-" not in headers["Authorization"]


def test_agent_healthz() -> None:
    """Assert GET /healthz on the agent is ok and does not require a vendor key.

    Used by: pytest. Production code does not call it.
    Changing this: makes the agent liveness check depend on Postgres or Redis.
    Test: `uv run pytest tests/test_agent.py::test_agent_healthz`.
    """
    response = TestClient(agent_app).get("/healthz")
    assert response.status_code == 200
    assert response.json()["status"] == "ok"
    assert response.json()["service"] == "refund-agent"


def test_refund_requires_a_message() -> None:
    """Assert POST /refund without a message is 400 and does not echo a body.

    Used by: pytest. Production code does not call it.
    Changing this: runs the tool loop for an empty message, or returns the request body.
    Test: `uv run pytest tests/test_agent.py::test_refund_requires_a_message`.
    """
    response = TestClient(agent_app).post("/refund", json={})
    assert response.status_code == 400
    assert response.json() == {"error": "message is required"}


def test_tools_mask_the_row_and_refund_writes_status(stack: str) -> None:
    """Assert search finds 1001, the result omits the phone, and issue_refund writes the row.

    Used by: pytest. Production code does not call it.
    Changing this: returns the customer phone or leaves the seeded order delivered.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    del stack
    found = search_orders("+91 " + SEED_PHONE)
    orders = found["orders"]
    assert isinstance(orders, list)
    assert orders[0]["order_id"] == SEED_ID
    assert orders[0]["status"] == "delivered"
    assert orders[0]["refundable"] is True
    assert set(orders[0]) == {"order_id", "status", "amount_inr", "refundable"}
    assert search_orders("[PHONE_1]") == {"orders": []}
    assert search_orders("9123456789") == {"orders": []}
    fetched = get_order(SEED_ID)
    assert fetched["order_id"] == SEED_ID
    assert "phone" not in fetched
    policy = get_refund_policy()
    assert SEED_PHONE not in policy["policy"]
    assert SEED_EMAIL not in policy["policy"]
    refunded = issue_refund(SEED_ID)
    assert refunded["status"] == "refunded"
    assert refunded["refundable"] is False
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute("SELECT status, refundable, phone FROM orders WHERE id = %s", (SEED_ID,)).fetchone()
    assert row is not None
    assert row[0] == "refunded"
    assert row[1] is False
    assert row[2] == SEED_PHONE


def _post(message: str) -> dict[str, object]:
    """POST one operator message to the agent and return the JSON object.

    Used by: the two exit tests.
    Changing this: calls the provider from the test instead of the agent route.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    response = TestClient(agent_app).post("/refund", json={"message": message})
    assert response.status_code == 200
    loaded = response.json()
    assert isinstance(loaded, dict)
    assert set(loaded) == {"decision"}
    return loaded


def _drain() -> None:
    """Insert every pending trace on this test's private stream.

    Used by: the exit tests, before they read the dashboard.
    Changing this: leaves the dashboard empty while the stream still holds the events.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    while asyncio.run(worker_consume()):
        pass


def _dashboard() -> dict[str, object]:
    """Load the dashboard JSON embedded in the control page.

    Used by: the refund exit test.
    Changing this: reads a different page or ignores the agent team.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    page = TestClient(control_app).get("/dashboard")
    assert page.status_code == 200
    marker = 'id="dashboard-data">'
    start = page.text.index(marker) + len(marker)
    end = page.text.index("</script>", start)
    loaded = json.loads(page.text[start:end])
    assert isinstance(loaded, dict)
    return loaded


def _bodies() -> list[dict[str, object]]:
    """Return the provider bodies the mock recorded, in call order.

    Used by: the exit tests.
    Changing this: hides a later tool round. The authorization is not part of the body.
    Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    bodies: list[dict[str, object]] = []
    for item in _Handler.seen:
        body = item.get("body")
        assert isinstance(body, dict)
        bodies.append(body)
    return bodies


def _trace_messages() -> str:
    """Return every stored trace message body for this database.

    Used by: the phone exit test. The worker has already inserted the rows.
    Changing this: reads a different table and misses a leaked phone in the trace.
    Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        rows = conn.execute("SELECT messages::text FROM traces").fetchall()
    return "\n".join("" if row[0] is None else str(row[0]) for row in rows)


def _redis_keys() -> set[str]:
    """Return the Redis key names visible to this process.

    Used by: the phone exit test, once before the refund call and once after it.
    Changing this: treats an old trace stream as part of this request. Cache tests
    left streams that contain the same example phone.
    Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """

    async def load() -> set[str]:
        """Read the key names and close the client.

        Used by: _redis_keys.
        Changing this: leaves the client open or returns values instead of names.
        Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        try:
            return set(await client.keys("*"))
        finally:
            await client.aclose()

    return asyncio.run(load())


def _redis_text(only: set[str]) -> str:
    """Return the values of the named Redis keys, including stream entries.

    Used by: the phone exit test for keys this request created. The token map must not appear.
    Changing this: skips the trace stream and misses a raw phone stored on an event.
    Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """

    async def dump() -> str:
        """Read the selected keys and close the client.

        Used by: _redis_text.
        Changing this: leaves the client open or skips a stream that holds the event.
        Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
        """
        client = Redis.from_url(os.environ["REDIS_URL"], decode_responses=True)
        chunks: list[str] = []
        try:
            for key in sorted(only):
                if not await client.exists(key):
                    continue
                kind = await client.type(key)
                if kind == "string":
                    chunks.append(str(await client.get(key) or ""))
                elif kind == "hash":
                    chunks.append(json.dumps(await client.hgetall(key)))
                elif kind == "stream":
                    chunks.append(json.dumps(await client.xrange(key)))
                elif kind == "zset":
                    chunks.append(json.dumps(await client.zrange(key, 0, -1, withscores=True)))
                elif kind == "list":
                    chunks.append(json.dumps(await client.lrange(key, 0, -1)))
                elif kind == "set":
                    chunks.append(json.dumps(sorted(await client.smembers(key))))
        finally:
            await client.aclose()
        return "\n".join(chunks)

    return asyncio.run(dump())


def _assert_no_secret(text: str) -> None:
    """Assert the raw phone, the email, and the customer name are absent.

    Used by: the phone exit test for the decision, the provider bodies, the traces, and Redis.
    Changing this: lets a masked field check pass while the digits are still present.
    Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    assert SEED_PHONE not in text
    assert "+91 " + SEED_PHONE not in text
    assert SEED_EMAIL not in text
    assert "Asha" not in text


def test_refund_order_1001_is_grounded_on_the_dashboard(stack: str) -> None:
    """Assert a refund of order 1001 is decided from the row and the dashboard shows the traces.

    Used by: pytest. Production code does not call it.
    Changing this: approves the refund without get_order and issue_refund, or hides the
    agent team, the provider, the token totals, or the rupee cost.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    del stack
    loaded = _post("refund order 1001")
    decision = str(loaded["decision"])
    assert SEED_ID in decision
    assert "refunded" in decision
    _drain()
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute("SELECT status FROM orders WHERE id = %s", (SEED_ID,)).fetchone()
    assert row is not None
    assert row[0] == "refunded"
    bodies = _bodies()
    assert len(bodies) == 3
    assert [call["function"]["name"] for call in _calls(bodies[1])] == ["get_order"]
    assert [call["function"]["name"] for call in _calls(bodies[2])] == ["get_order", "issue_refund"]
    data = _dashboard()
    spend = [item for item in data["spend_by_team"] if item["team_name"] == AGENT_NAME]
    assert len(spend) == 1
    assert int(spend[0]["requests"]) == 3
    assert Decimal(str(spend[0]["inr"])) > 0
    recent = [item for item in data["recent"] if item["team_name"] == AGENT_NAME]
    assert len(recent) == 3
    for item in recent:
        assert item["provider"] == "xai"
        assert item["outbound_model"] == "grok-4.7"
        assert item["prompt_tokens"] == 11
        assert item["completion_tokens"] == 2
        assert Decimal(str(item["inr"])) > 0
        assert item["status"] == "success"
    for seen in _Handler.seen:
        assert seen["authorization"] == "Bearer vendor-xai"


def _calls(body: dict[str, object]) -> list[dict[str, object]]:
    """Return tool calls requested in one provider body. The final answer has none.

    Used by: the refund exit test.
    Changing this: counts a tool the model did not ask for.
    Test: `uv run pytest tests/test_agent.py::test_refund_order_1001_is_grounded_on_the_dashboard`.
    """
    messages = body.get("messages")
    found: list[dict[str, object]] = []
    if not isinstance(messages, list):
        return found
    for message in messages:
        if not isinstance(message, dict) or message.get("role") != "assistant":
            continue
        calls = message.get("tool_calls")
        if not isinstance(calls, list):
            continue
        for call in calls:
            if isinstance(call, dict) and isinstance(call.get("function"), dict):
                found.append(call)
    return found


def test_phone_search_finds_1001_and_keeps_the_token(
    stack: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """Assert a phone search finds 1001 and the provider body and trace keep [PHONE_1].

    Used by: pytest. Production code does not call it.
    Changing this: queries the raw digits, stores them on the trace, or returns a
    different order. The token map stays out of Redis and the logs.
    Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    del stack
    caplog.set_level(logging.INFO)
    before = _redis_keys()
    message = f"Find orders for +91 {SEED_PHONE} and {SEED_EMAIL}"
    loaded = _post(message)
    decision = str(loaded["decision"])
    assert SEED_ID in decision
    assert "delivered" in decision
    _assert_no_secret(decision)
    bodies = _bodies()
    assert len(bodies) == 2
    first_user = _user_text(bodies[0])
    assert "[PHONE_1]" in first_user
    assert "[EMAIL_1]" in first_user
    blob = json.dumps(bodies)
    assert "[PHONE_1]" in blob
    _assert_no_secret(blob)
    tool_messages = [
        str(message.get("content") or "")
        for body in bodies
        for message in body["messages"]
        if isinstance(message, dict) and message.get("role") == "tool"
    ]
    assert len(tool_messages) == 1
    parsed = json.loads(tool_messages[0])
    assert set(parsed) == {"orders"}
    assert parsed["orders"][0]["order_id"] == SEED_ID
    assert set(parsed["orders"][0]) == {"order_id", "status", "amount_inr", "refundable"}
    _drain()
    traces = _trace_messages()
    assert "[PHONE_1]" in traces
    assert "[EMAIL_1]" in traces
    _assert_no_secret(traces)
    _assert_no_secret(_redis_text(_redis_keys() - before))
    _assert_no_secret(caplog.text)
    with psycopg.connect(os.environ["DATABASE_URL"]) as conn:
        row = conn.execute("SELECT status, phone FROM orders WHERE id = %s", (SEED_ID,)).fetchone()
    assert row is not None
    assert row[0] == "delivered"
    assert row[1] == SEED_PHONE
    for seen in _Handler.seen:
        assert seen["authorization"] == "Bearer vendor-xai"
