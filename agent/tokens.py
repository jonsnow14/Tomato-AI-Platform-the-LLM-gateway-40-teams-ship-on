"""Request-scoped token map for the refund agent.

The agent replaces email, PAN, Aadhaar, and phone spans with numbered tokens
before a message reaches the gateway. The map from token to raw text stays in
memory for that one operator request. It is not logged and it is not written
to Redis, Postgres, or the trace.
"""

from __future__ import annotations

import re
from collections.abc import Mapping

_EMAIL = re.compile(r"(?<![\w.+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?![\w.-])")
_PAN = re.compile(r"(?<![A-Za-z])[A-Z]{5}[0-9]{4}[A-Z](?![A-Za-z])")
_AADHAAR = re.compile(r"(?<!\d)(?:[2-9]\d{3}(?:[ -]\d{4}){2}|[2-9]\d{11})(?!\d)")
_PHONE = re.compile(r"(?<!\d)(?:\+91[\s-]?)?[6-9]\d{9}(?!\d)|(?<!\d)0[6-9]\d{9}(?!\d)")
_LITERAL = re.compile(r"\[(?:PHONE|EMAIL|AADHAAR|PAN)_\d+\]", re.IGNORECASE)

# Email, then PAN, then Aadhaar, then phone. A later match that overlaps a kept span is dropped.
_PATTERNS = (
    ("email", _EMAIL),
    ("pan", _PAN),
    ("aadhaar", _AADHAAR),
    ("phone", _PHONE),
)
_LABELS = {"email": "EMAIL", "pan": "PAN", "aadhaar": "AADHAAR", "phone": "PHONE"}


class SpanBook:
    """The in-memory map for one operator request. Tokens point at the raw spans.

    Used by: tokenize_text, substitute, and agent.loop.decide. The book is discarded when
    decide returns. Nothing in this class writes Redis, Postgres, or a log line.
    Changing this: reuses a token for a different span, or keeps the raw value after the
    request. A second request must start from an empty book.
    Test: `uv run pytest tests/test_agent.py::test_tokens_are_numbered_and_a_phone_is_reused`.
    """

    def __init__(self) -> None:
        """Start an empty map. No token has a raw value yet.

        Used by: agent.loop.decide at the start of one operator request.
        Changing this: shares spans across requests. The raw phone would outlive the call.
        Test: `uv run pytest tests/test_agent.py::test_tokens_are_numbered_and_a_phone_is_reused`.
        """
        self.values: dict[str, str] = {}
        self.by_raw: dict[tuple[str, str], str] = {}
        self.counts: dict[str, int] = {}
        self.reserved: set[str] = set()

    def __repr__(self) -> str:
        """Return a count only. The raw spans are not part of the text.

        Used by: debugging and assertion output if a test prints the book.
        Changing this: puts a phone or email into a log or a traceback that prints the book.
        Test: `uv run pytest tests/test_agent.py::test_tokens_are_numbered_and_a_phone_is_reused`.
        """
        return f"SpanBook(entries={len(self.values)})"

    def token_for(self, kind: str, raw: str) -> str:
        """Return the numbered token for this raw span, reusing it when the same span repeats.

        Used by: tokenize_text while it walks non-overlapping matches.
        Changing this: mints a second token for the same phone, so search_orders cannot
        substitute the token the model saw. A reserved literal such as [PHONE_1] is not reused.
        Test: `uv run pytest tests/test_agent.py::test_tokens_are_numbered_and_a_phone_is_reused`.
        """
        existing = self.by_raw.get((kind, raw))
        if existing is not None:
            return existing
        label = _LABELS[kind]
        number = self.counts.get(kind, 0)
        while True:
            number += 1
            token = f"[{label}_{number}]"
            if token not in self.values and token.lower() not in self.reserved:
                break
        self.counts[kind] = number
        self.values[token] = raw
        self.by_raw[(kind, raw)] = token
        return token


def _reserve_literals(text: str, book: SpanBook) -> None:
    """Remember numbered tokens already written in text so a new span does not reuse them.

    Used by: tokenize_text before it assigns tokens. The literal is not given a raw value.
    Changing this: turns a model token into a second phone, or overwrites [PHONE_1] when
    the user already typed that token. Matching is case-insensitive.
    Test: `uv run pytest tests/test_agent.py::test_an_existing_phone_token_is_not_reused`.
    """
    for match in _LITERAL.finditer(text):
        book.reserved.add(match.group(0).lower())


def _overlaps(start: int, end: int, kept: list[tuple[int, int, str, str]]) -> bool:
    """Return whether [start, end) hits a span already kept.

    Used by: _collect. A phone match inside an Aadhaar span is dropped.
    Changing this: lets the phone pattern consume digits that belong to an Aadhaar.
    Test: `uv run pytest tests/test_agent.py::test_a_grouped_aadhaar_is_not_a_phone`.
    """
    return any(start < prev_end and end > prev_start for prev_start, prev_end, _kind, _raw in kept)


def _collect(text: str) -> list[tuple[int, int, str, str]]:
    """Return non-overlapping spans in priority order, sorted by start.

    Used by: tokenize_text. The order is email, PAN, Aadhaar, then phone.
    Changing this: changes which class wins when two patterns match the same digits.
    A grouped Aadhaar must stay Aadhaar.
    Test: `uv run pytest tests/test_agent.py::test_a_grouped_aadhaar_is_not_a_phone`.
    """
    kept: list[tuple[int, int, str, str]] = []
    for kind, pattern in _PATTERNS:
        for match in pattern.finditer(text):
            start, end = match.span()
            if _overlaps(start, end, kept):
                continue
            kept.append((start, end, kind, match.group(0)))
    kept.sort(key=lambda item: item[0])
    return kept


def tokenize_text(text: str, book: SpanBook) -> str:
    """Replace sensitive spans in one string. Existing numbered tokens stay as written.

    Used by: agent.loop.decide for the operator message, and again for any model text
    that would be sent back through the gateway.
    Changing this: sends a raw phone or email to the gateway, or renumbers a token the
    model must pass to search_orders. The book is updated in place.
    Test: `uv run pytest tests/test_agent.py::test_tokens_are_numbered_and_a_phone_is_reused`.
    """
    _reserve_literals(text, book)
    spans = _collect(text)
    if not spans:
        return text
    parts: list[str] = []
    cursor = 0
    for start, end, kind, raw in spans:
        parts.append(text[cursor:start])
        parts.append(book.token_for(kind, raw))
        cursor = end
    parts.append(text[cursor:])
    return "".join(parts)


def tokenize_message(message: Mapping[str, object], book: SpanBook) -> dict[str, object]:
    """Copy one chat message and tokenize its content and tool-call argument strings.

    Used by: agent.loop.decide before an assistant message is appended for the next
    gateway call. The copy is what the gateway is allowed to see.
    Changing this: forwards a raw span the model echoed, or tokenizes the local tool
    arguments after substitution and searches for the token instead of the phone.
    Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    cloned: dict[str, object] = dict(message)
    content = cloned.get("content")
    if isinstance(content, str):
        cloned["content"] = tokenize_text(content, book)
    calls = cloned.get("tool_calls")
    if isinstance(calls, list):
        copied_calls: list[object] = []
        for call in calls:
            if not isinstance(call, dict):
                copied_calls.append(call)
                continue
            copied = dict(call)
            function = copied.get("function")
            if isinstance(function, dict):
                function = dict(function)
                arguments = function.get("arguments")
                if isinstance(arguments, str):
                    function["arguments"] = tokenize_text(arguments, book)
                copied["function"] = function
            copied_calls.append(copied)
        cloned["tool_calls"] = copied_calls
    return cloned


def substitute(text: str, book: SpanBook) -> str:
    """Replace tokens in a tool-argument string with the raw spans. The caller must not send this.

    Used by: agent.loop when it is about to run search_orders locally. Longer tokens are
    replaced first so [PHONE_10] is not partly rewritten as [PHONE_1].
    Changing this: queries the mock table with the token, or puts the raw phone back into
    a message that returns to the gateway. This result stays inside the agent process.
    Test: `uv run pytest tests/test_agent.py::test_tokens_are_numbered_and_a_phone_is_reused`.
    """
    result = text
    for token in sorted(book.values, key=len, reverse=True):
        result = result.replace(token, book.values[token])
    return result
