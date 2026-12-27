"""A small JSON Schema check for response_format. It is not a full draft validator.

The gateway uses it when a request carries a JSON schema. One repair call is
allowed. json_object without a schema does not ask for a repair.
"""

from __future__ import annotations

import json
from typing import Any


def response_schema(body: dict[str, object]) -> dict[str, Any] | None:
    """Return the JSON schema on response_format, or None when repair does not apply.

    Used by: gateway.chat._one_provider. A json_schema object may nest the schema under
    json_schema.schema or under schema. json_object has no schema and returns None.
    Changing this: repairs ordinary text, or skips a request that asked for a schema.
    The returned object is the client's schema, not a copy.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json`.
    """
    fmt = body.get("response_format")
    if not isinstance(fmt, dict):
        return None
    if fmt.get("type") == "json_object":
        return None
    nested = fmt.get("json_schema")
    schema: object = None
    if isinstance(nested, dict) and isinstance(nested.get("schema"), dict):
        schema = nested["schema"]
    elif isinstance(fmt.get("schema"), dict):
        schema = fmt["schema"]
    if fmt.get("type") not in {None, "json_schema"} and schema is None:
        return None
    if not isinstance(schema, dict):
        return None
    return schema


def schema_errors(text: str, schema: dict[str, Any]) -> list[str]:
    """Return validator errors for one assistant string. An empty list means it matches.

    Used by: gateway.chat before it decides to send the one repair call.
    Changing this: accepts broken JSON, or repairs a body that already matched. The errors
    do not include the raw assistant text. A decode failure is the single error "not json".
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json tests/test_judge.py::test_a_failed_schema_repair_adds_an_error`.
    """
    try:
        value = json.loads(text)
    except json.JSONDecodeError:
        return ["not json"]
    return _errors(value, schema, "$")[:20]


def _type_ok(value: object, expected: object) -> bool:
    """Return whether value matches a JSON Schema type name, or a list of type names.

    Used by: _errors. Boolean is not a number and not an integer.
    Changing this: treats true as an integer, or rejects a whole number as a number.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json`.
    """
    if isinstance(expected, list):
        return any(_type_ok(value, item) for item in expected)
    if expected == "string":
        return isinstance(value, str)
    if expected == "number":
        return isinstance(value, (int, float)) and not isinstance(value, bool)
    if expected == "integer":
        return isinstance(value, int) and not isinstance(value, bool)
    if expected == "boolean":
        return isinstance(value, bool)
    if expected == "array":
        return isinstance(value, list)
    if expected == "object":
        return isinstance(value, dict)
    if expected == "null":
        return value is None
    return True


def _errors(value: object, schema: object, path: str) -> list[str]:
    """Walk one schema node and return the errors under path.

    Used by: schema_errors. Objects check required keys, property types, and
    additionalProperties false. Arrays check items. enum is an exact membership test.
    Changing this: hides a missing required key or rejects a property the schema allows.
    Test: `uv run pytest tests/test_judge.py::test_schema_repair_returns_valid_json`.
    """
    if not isinstance(schema, dict):
        return []
    expected = schema.get("type")
    if expected is not None and not _type_ok(value, expected):
        return [f"{path} expected {expected}"]
    found: list[str] = []
    if expected == "object" or (expected is None and isinstance(value, dict) and "properties" in schema):
        if not isinstance(value, dict):
            return [f"{path} expected object"]
        required = schema.get("required")
        if isinstance(required, list):
            for key in required:
                if isinstance(key, str) and key not in value:
                    found.append(f"{path} missing {key}")
        props = schema.get("properties")
        if not isinstance(props, dict):
            props = {}
        additional = schema.get("additionalProperties", True)
        for key, item in value.items():
            if key in props:
                found.extend(_errors(item, props[key], f"{path}.{key}"))
            elif additional is False:
                found.append(f"{path} unexpected {key}")
            elif isinstance(additional, dict):
                found.extend(_errors(item, additional, f"{path}.{key}"))
    if expected == "array" and isinstance(value, list) and isinstance(schema.get("items"), dict):
        items = schema["items"]
        for index, item in enumerate(value):
            found.extend(_errors(item, items, f"{path}[{index}]"))
    if "enum" in schema and isinstance(schema["enum"], list) and value not in schema["enum"]:
        found.append(f"{path} not in enum")
    return found
