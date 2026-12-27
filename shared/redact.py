"""One-way PII redaction for the gateway.

The scan is one pass. Email wins, then PAN, then Aadhaar, then phone. The
replacements are [EMAIL], [PAN], [AADHAAR], and [PHONE]. A second pass finds
nothing. Numbered agent tokens such as [PHONE_1] match none of the patterns,
so they stay as written. The refund agent keeps the reversible map.
"""

from __future__ import annotations

import re

_EMAIL = re.compile(r"(?<![\w.+-])[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}(?![\w.-])")
_PAN = re.compile(r"(?<![A-Za-z])[A-Z]{5}[0-9]{4}[A-Z](?![A-Za-z])")
_AADHAAR = re.compile(r"(?<!\d)(?:[2-9]\d{3}(?:[ -]\d{4}){2}|[2-9]\d{11})(?!\d)")
_PHONE = re.compile(r"(?<!\d)(?:\+91[\s-]?)?[6-9]\d{9}(?!\d)|(?<!\d)0[6-9]\d{9}(?!\d)")

_PATTERNS = (
    ("email", _EMAIL),
    ("pan", _PAN),
    ("aadhaar", _AADHAAR),
    ("phone", _PHONE),
)
_PLACEHOLDERS = {
    "email": "[EMAIL]",
    "pan": "[PAN]",
    "aadhaar": "[AADHAAR]",
    "phone": "[PHONE]",
}


def _overlaps(start: int, end: int, kept: list[tuple[int, int, str]]) -> bool:
    """Return whether [start, end) hits a span already kept.

    Used by: _collect. A phone match inside an Aadhaar span is dropped.
    Changing this: lets the phone pattern consume digits that belong to an Aadhaar.
    A grouped Aadhaar must stay [AADHAAR].
    Test: `uv run pytest tests/test_judge.py::test_a_grouped_aadhaar_is_stored_as_aadhaar tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    return any(start < prev_end and end > prev_start for prev_start, prev_end, _kind in kept)


def _collect(text: str) -> list[tuple[int, int, str]]:
    """Return non-overlapping spans in priority order, sorted by start.

    Used by: redact_text. The order is email, PAN, Aadhaar, then phone.
    Changing this: changes which class wins when two patterns match the same characters.
    Numbered tokens are not spans, because they match none of the four patterns.
    Test: `uv run pytest tests/test_judge.py::test_pii_is_absent_from_the_recorded_body`.
    """
    kept: list[tuple[int, int, str]] = []
    for kind, pattern in _PATTERNS:
        for match in pattern.finditer(text):
            start, end = match.span()
            if _overlaps(start, end, kept):
                continue
            kept.append((start, end, kind))
    kept.sort(key=lambda item: item[0])
    return kept


def redact_text(text: str) -> tuple[str, int]:
    """Replace sensitive spans in one string. Return the text and how many spans were replaced.

    Used by: redact_messages, and gateway.chat when it builds the schema-repair note.
    Changing this: sends a raw phone, email, Aadhaar, or PAN to a provider or a trace, or
    rewrites [PHONE_1]. A second call on the result returns the same text and a count of zero.
    Test: `uv run pytest tests/test_judge.py::test_pii_is_absent_from_the_recorded_body tests/test_judge.py::test_a_grouped_aadhaar_is_stored_as_aadhaar tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    spans = _collect(text)
    if not spans:
        return text, 0
    parts: list[str] = []
    cursor = 0
    for start, end, kind in spans:
        parts.append(text[cursor:start])
        parts.append(_PLACEHOLDERS[kind])
        cursor = end
    parts.append(text[cursor:])
    return "".join(parts), len(spans)


def _redact_content(content: object) -> tuple[object, int]:
    """Redact a message content string or a list of text parts. Leave other shapes alone.

    Used by: redact_messages for content, and _redact_calls for argument strings.
    Changing this: leaves a phone inside a text part, or redacts a non-text part such as an image id.
    Test: `uv run pytest tests/test_judge.py::test_pii_is_absent_from_the_recorded_body`.
    """
    if isinstance(content, str):
        return redact_text(content)
    if not isinstance(content, list):
        return content, 0
    total = 0
    changed = False
    parts: list[object] = []
    for part in content:
        if isinstance(part, str):
            text, count = redact_text(part)
            total += count
            changed = changed or text != part
            parts.append(text)
            continue
        if isinstance(part, dict) and isinstance(part.get("text"), str):
            text, count = redact_text(str(part["text"]))
            total += count
            if text != part["text"]:
                changed = True
                part = {**part, "text": text}
            parts.append(part)
            continue
        parts.append(part)
    if not changed:
        return content, total
    return parts, total


def _redact_calls(calls: list[object]) -> tuple[list[object], int]:
    """Redact tool-call argument strings. Tool names and call ids stay as written.

    Used by: redact_messages when a message carries tool_calls.
    Changing this: sends a raw phone inside arguments, or renames the tool. The gateway
    does not run the tool.
    Test: `uv run pytest tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    total = 0
    changed = False
    copied: list[object] = []
    for call in calls:
        if not isinstance(call, dict):
            copied.append(call)
            continue
        function = call.get("function")
        if not isinstance(function, dict) or not isinstance(function.get("arguments"), str):
            copied.append(call)
            continue
        arguments, count = redact_text(str(function["arguments"]))
        total += count
        if arguments == function["arguments"]:
            copied.append(call)
            continue
        changed = True
        new_function = dict(function)
        new_function["arguments"] = arguments
        new_call = dict(call)
        new_call["function"] = new_function
        copied.append(new_call)
    if not changed:
        return calls, total
    return copied, total


def redact_messages(messages: object) -> int:
    """Redact every message in place. Return how many spans were replaced.

    Used by: gateway.chat before the trace copy, the cache lookup, and the provider body.
    Changing this: stores raw PII, or redacts a role or a tool name. Only content strings,
    text parts, and tool-call argument strings are scanned. A list that is not messages
    is left unchanged and counts as zero.
    Test: `uv run pytest tests/test_judge.py::test_pii_is_absent_from_the_recorded_body tests/test_cache.py::test_a_phone_is_a_miss_on_both_calls_and_is_not_stored tests/test_agent.py::test_phone_search_finds_1001_and_keeps_the_token`.
    """
    if not isinstance(messages, list):
        return 0
    total = 0
    for index, message in enumerate(messages):
        if not isinstance(message, dict):
            continue
        copied = dict(message)
        changed = False
        content, count = _redact_content(copied.get("content"))
        total += count
        if content is not copied.get("content"):
            copied["content"] = content
            changed = True
        calls = copied.get("tool_calls")
        if isinstance(calls, list):
            new_calls, call_count = _redact_calls(calls)
            total += call_count
            if new_calls is not calls:
                copied["tool_calls"] = new_calls
                changed = True
        if changed:
            messages[index] = copied
    return total


def _flatten(content: object) -> str:
    """Join the text of one message content value.

    Used by: topic_blocked. A list of parts contributes each text field.
    Changing this: hides a blocked word that was sent as a text part.
    Test: `uv run pytest tests/test_judge.py::test_blocked_topic_never_reaches_a_provider`.
    """
    if isinstance(content, str):
        return content
    if not isinstance(content, list):
        return ""
    parts: list[str] = []
    for part in content:
        if isinstance(part, str):
            parts.append(part)
        elif isinstance(part, dict) and isinstance(part.get("text"), str):
            parts.append(str(part["text"]))
    return "\n".join(parts)


def topic_blocked(messages: object, topics: tuple[str, ...] | list[str]) -> bool:
    """Return whether a blocked topic is a case-insensitive substring of user or system text.

    Used by: gateway.chat after redaction and before the cache lookup. A hit does not call a
    provider and does not write the cache.
    Changing this: lets a blocked topic through, or blocks a word that appears only in a tool
    result. Blank topics do not match. The comparison is a substring, not a whole word.
    Test: `uv run pytest tests/test_judge.py::test_blocked_topic_never_reaches_a_provider`.
    """
    needles = [topic.strip().lower() for topic in topics if isinstance(topic, str) and topic.strip()]
    if not needles or not isinstance(messages, list):
        return False
    chunks: list[str] = []
    for message in messages:
        if not isinstance(message, dict) or message.get("role") not in {"user", "system"}:
            continue
        chunks.append(_flatten(message.get("content")).lower())
    haystack = "\n".join(chunks)
    return any(needle in haystack for needle in needles)
