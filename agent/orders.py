"""Mock order tools. They run only inside the refund agent.

The rows live in Postgres. Tool results that go back through the gateway carry
order_id, status, amount_inr, and refundable. Phone, email, and customer name
stay in the table and are not part of the tool result.
"""

from __future__ import annotations

import logging
import os
import re

import psycopg

log = logging.getLogger("refund-agent")

SEED_ID = "1001"
SEED_PHONE = "9876543210"
SEED_EMAIL = "asha.rao@example.com"


def _connect() -> psycopg.Connection:
    """Open a Postgres connection from DATABASE_URL.

    Used by: the tool functions in this module.
    Changing this: points the mock orders at the wrong database. connect_timeout stays
    short so a dead database fails the tool instead of hanging the agent.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3)


def _public(order_id: str, status: str, amount_inr: str, refundable: bool) -> dict[str, object]:
    """Return the four fields the model is allowed to see for one order.

    Used by: get_order, search_orders, and issue_refund.
    Changing this: adds the phone, email, or customer name to a tool result that is sent
    through the gateway. The amount is the numeric text from Postgres.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    return {
        "order_id": order_id,
        "status": status,
        "amount_inr": amount_inr,
        "refundable": refundable,
    }


def _missing(order_id: str) -> dict[str, object]:
    """Return a public row that says the order id was not found.

    Used by: get_order and issue_refund when the id matches nothing.
    Changing this: invents a refundable order, or copies a phone into the order_id field
    without a later tokenize step. The caller still tokenizes the JSON before the gateway.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    return _public(order_id, "missing", "0", False)


def phone_key(value: str) -> str:
    """Return the 10-digit Indian mobile, or an empty string when the value is not one.

    Used by: search_orders before the SQL comparison. A leading 91 or a single leading 0
    is stripped when that leaves 10 digits. A value that still contains a token bracket
    is rejected so the token itself is never queried.
    Changing this: misses the seeded order, or matches a different digit string.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    if "[" in value or "]" in value:
        return ""
    digits = re.sub(r"\D", "", value)
    if digits.startswith("91") and len(digits) == 12:
        digits = digits[2:]
    elif digits.startswith("0") and len(digits) == 11:
        digits = digits[1:]
    if re.fullmatch(r"[6-9]\d{9}", digits):
        return digits
    return ""


def get_order(order_id: str) -> dict[str, object]:
    """Fetch one order by id. The result has no phone, email, or customer name.

    Used by: run_tool when the model calls get_order.
    Changing this: returns the private columns or looks up a different id. A missing id
    is status missing, not an exception.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    with _connect() as conn:
        row = conn.execute(
            """
            SELECT id, status, amount_inr::text, refundable
            FROM orders
            WHERE id = %s
            """,
            (order_id,),
        ).fetchone()
    if row is None:
        return _missing(order_id)
    return _public(str(row[0]), str(row[1]), str(row[2]), bool(row[3]))


def search_orders(phone: str) -> dict[str, object]:
    """Find orders for one phone. The result list uses the same four public fields.

    Used by: run_tool when the model calls search_orders. The agent substitutes the raw
    phone from the token map before this runs. An unknown token yields an empty list
    and does not query that token.
    Changing this: returns another customer's phone, or fails to find the seeded row
    for +91 and a leading 0. Matching uses the last 10 stored digits.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    key = phone_key(phone)
    if not key:
        return {"orders": []}
    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT id, status, amount_inr::text, refundable
            FROM orders
            WHERE right(regexp_replace(phone, '[^0-9]', '', 'g'), 10) = %s
            ORDER BY id
            """,
            (key,),
        ).fetchall()
    orders = [_public(str(row[0]), str(row[1]), str(row[2]), bool(row[3])) for row in rows]
    return {"orders": orders}


def issue_refund(order_id: str) -> dict[str, object]:
    """Mark a refundable order refunded and return the public row. The reason is not stored.

    Used by: run_tool when the model calls issue_refund. A reason argument is ignored so
    a phone typed as the reason cannot land in Postgres.
    Changing this: refunds an order that is not refundable, or leaves the seeded row
    delivered. A missing id returns status missing and writes nothing.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    with _connect() as conn:
        with conn.transaction():
            row = conn.execute(
                """
                UPDATE orders
                SET status = 'refunded', refundable = false
                WHERE id = %s AND refundable = true
                RETURNING id, status, amount_inr::text, refundable
                """,
                (order_id,),
            ).fetchone()
    if row is None:
        return get_order(order_id)
    return _public(str(row[0]), str(row[1]), str(row[2]), bool(row[3]))


def get_refund_policy() -> dict[str, str]:
    """Return the refund rule. It names no customer, phone, or email.

    Used by: run_tool when the model calls get_refund_policy.
    Changing this: puts a seeded phone or email into the tool result. The rule is to
    refund only when the public row says refundable.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    return {
        "policy": (
            "Refund a delivered order only when refundable is true. "
            "Use the order id from the tool result. Do not invent an order."
        )
    }


def run_tool(name: str, args: dict[str, object]) -> dict[str, object]:
    """Dispatch one tool by name. Database errors become a public error row.

    Used by: agent.loop after it has substituted tokens in the arguments.
    Changing this: runs a tool in the gateway, or logs the arguments. The exception
    text is not returned and not logged, because Postgres can include the parameter.
    Test: `uv run pytest tests/test_agent.py::test_tools_mask_the_row_and_refund_writes_status`.
    """
    try:
        if name == "get_order":
            return get_order(str(args.get("order_id") or ""))
        if name == "search_orders":
            return search_orders(str(args.get("phone") or ""))
        if name == "issue_refund":
            return issue_refund(str(args.get("order_id") or ""))
        if name == "get_refund_policy":
            return get_refund_policy()
    except psycopg.Error as exc:
        log.warning("refund tool failed (%s)", exc.__class__.__name__)
        return _public("", "error", "0", False)
    return _public("", "unknown_tool", "0", False)
