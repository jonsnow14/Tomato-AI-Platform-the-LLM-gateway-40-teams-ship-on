"""Resolve a prompt version and render it into the system message.

The gateway reads Redis key prompt:<name> first. A miss loads Postgres once
and refills the key. Promote replaces that key in the same control handler.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from dataclasses import dataclass

import psycopg
from fastapi.responses import JSONResponse
from redis.asyncio import Redis

from shared.auth import TeamKey
from shared.errors import error_response

log = logging.getLogger("shared.prompts")

NAME_RE = re.compile(r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")
_PLACEHOLDER = re.compile(r"\{\{\s*([A-Za-z0-9_]+)\s*\}\}")


@dataclass(frozen=True)
class PromptChoice:
    """One prompt to render: name, version token, and template variables.

    Used by: apply_prompt after the header, the body, and the pinned prompt are parsed.
    Changing this: changes which template is inserted as the system message. version is the
    word active or a version number. variables replace {{placeholders}}.
    Test: `uv run pytest tests/test_prompts.py`.
    """

    name: str
    version: str
    variables: dict[str, object]


def prompt_redis_key(name: str) -> str:
    """Return the Redis key prompt:<name>. The value is a JSON snapshot with no TTL.

    Used by: the Redis read and write helpers in this module.
    Changing this: makes the gateway miss every prompt until control publishes again. The
    apikey snapshot does not carry the template.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    return f"prompt:{name}"


def render_template(template: str, variables: dict[str, object]) -> str:
    """Replace {{name}} placeholders. A name that is not in variables stays as written.

    Used by: apply_prompt, before the rendered text becomes the system message.
    Changing this: sends the raw template, or fills a placeholder the caller did not set.
    Spaces inside the braces are ignored. Unknown names are left in place.
    Test: `uv run pytest tests/test_prompts.py::test_render_keeps_unknown_placeholders`.
    """

    def replace(match: re.Match[str]) -> str:
        """Return the variable text, or the original placeholder when the name is absent.

        Used by: render_template, once per placeholder.
        Changing this: drops unknown placeholders or stringifies a missing name as empty.
        Test: `uv run pytest tests/test_prompts.py::test_render_keeps_unknown_placeholders`.
        """
        key = match.group(1)
        if key not in variables:
            return match.group(0)
        return _as_text(variables[key])

    return _PLACEHOLDER.sub(replace, template)


def _as_text(value: object) -> str:
    """Turn one variable value into template text. None is empty. Objects become JSON.

    Used by: render_template for a placeholder whose name is present.
    Changing this: changes the system message. Bools become true or false, not True or False.
    Test: `uv run pytest tests/test_prompts.py::test_render_keeps_unknown_placeholders`.
    """
    if value is None:
        return ""
    if isinstance(value, str):
        return value
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, (int, float)):
        return str(value)
    return json.dumps(value, separators=(",", ":"), sort_keys=True)


def install_system(messages: list[object], text: str) -> list[object]:
    """Return a new message list whose first system message is text. Insert one if needed.

    Used by: apply_prompt. The original list is left unchanged so a trace can keep the
    client messages.
    Changing this: leaves the provider without the prompt, or edits the caller's list in place.
    A later system message is not the one that is replaced.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    copied = [dict(item) if isinstance(item, dict) else item for item in messages]
    for item in copied:
        if isinstance(item, dict) and item.get("role") == "system":
            item["content"] = text
            return copied
    return [{"role": "system", "content": text}, *copied]


def _client() -> Redis:
    """Open a Redis client for one prompt command.

    Used by: the prompt snapshot read, write, and delete helpers.
    Changing this: stores bytes instead of JSON text, or shares a client across event loops.
    Each call opens and closes its own client.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    return Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)


def _schema(value: object) -> object:
    """Return a JSON value stored for a response schema. A JSON string is decoded.

    Used by: load_prompt_postgres when it copies prompt_versions.response_schema.
    Changing this: drops the schema from the snapshot or leaves a driver-specific object
    that Redis cannot store. The gateway does not enforce the schema.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return None
    return value


def load_prompt_postgres(name: str) -> dict[str, object] | None:
    """Load every version of one prompt. Return None when the name does not exist.

    Used by: load_prompt on a Redis miss, and publish_prompt after a control-plane write.
    Changing this: hides a version from the gateway or marks the wrong version active.
    The active field is an int, or None when every version is a draft.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        rows = conn.execute(
            """
            SELECT v.version, v.template, v.status, v.response_schema
            FROM prompts p
            JOIN prompt_versions v ON v.prompt_id = p.id
            WHERE p.name = %s
            ORDER BY v.version
            """,
            (name,),
        ).fetchall()
    if not rows:
        return None
    versions: dict[str, object] = {}
    active: int | None = None
    for version, template, status, schema in rows:
        versions[str(version)] = {
            "template": template,
            "status": status,
            "response_schema": _schema(schema),
        }
        if status == "active":
            active = int(version)
    return {"name": name, "active": active, "versions": versions}


async def read_prompt_redis(name: str) -> dict[str, object] | None:
    """Load a prompt snapshot from Redis. Return None on a miss or a bad payload.

    Used by: load_prompt, before Postgres.
    Changing this: makes every request hit Postgres, or accepts a snapshot that has no versions.
    A bad payload is a miss so Postgres can refill the key.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    client = _client()
    try:
        raw = await client.get(prompt_redis_key(name))
    finally:
        await client.aclose()
    if not raw:
        return None
    try:
        loaded = json.loads(raw)
    except json.JSONDecodeError:
        return None
    if not isinstance(loaded, dict) or not isinstance(loaded.get("versions"), dict):
        return None
    return loaded


async def write_prompt_redis(name: str, snapshot: dict[str, object]) -> None:
    """Store a prompt snapshot at prompt:<name> with no expiry.

    Used by: publish_prompt and load_prompt after a Postgres fill.
    Changing this: leaves the previous active version in Redis. The gateway reads Redis
    before Postgres, so a stale key hides a promote.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    client = _client()
    try:
        await client.set(prompt_redis_key(name), json.dumps(snapshot))
    finally:
        await client.aclose()


async def publish_prompt(name: str) -> None:
    """Replace the Redis snapshot with the Postgres rows for this prompt.

    Used by: the control prompt routes after create, a new version, and promote.
    Changing this: lets a promote succeed in Postgres while the next gateway call still
    renders the previous template. The key is deleted before the new value is set.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    loaded = await asyncio.to_thread(load_prompt_postgres, name)
    client = _client()
    try:
        key = prompt_redis_key(name)
        await client.delete(key)
        if loaded is not None:
            await client.set(key, json.dumps(loaded))
    finally:
        await client.aclose()


async def load_prompt(name: str) -> dict[str, object] | None:
    """Return the prompt snapshot. Redis wins. A miss loads Postgres and refills Redis.

    Used by: apply_prompt, and GET /api/prompts/{name}.
    Changing this: serves a deleted prompt from Redis, or skips the refill so the next
    call hits Postgres again. A Redis error falls through to Postgres.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    try:
        cached = await read_prompt_redis(name)
    except Exception as exc:
        log.warning("prompt redis read failed name=%s (%s)", name, exc.__class__.__name__)
        cached = None
    if cached is not None:
        return cached
    loaded = await asyncio.to_thread(load_prompt_postgres, name)
    if loaded is None:
        return None
    try:
        await write_prompt_redis(name, loaded)
    except Exception as exc:
        log.warning("prompt redis fill failed name=%s (%s)", name, exc.__class__.__name__)
    return loaded


def _invalid(message: str) -> JSONResponse:
    """Return 400 invalid_prompt.

    Used by: the header and body parsers in this module.
    Changing this: turns a bad prompt reference into a provider call. The code is invalid_prompt.
    Test: `uv run pytest tests/test_prompts.py::test_missing_prompt_is_rejected_before_a_provider`.
    """
    return error_response(400, message, "invalid_request_error", "invalid_prompt")


def _version_token(value: object) -> str | None:
    """Return active or a version number. Return None when the value is not a version.

    Used by: the header parser and the body prompt parser.
    Changing this: accepts a draft word other than active, or rejects an explicit version
    the eval runner sends.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        if value < 1:
            return None
        return str(value)
    if not isinstance(value, str):
        return None
    text = value.strip().lower()
    if text == "active":
        return "active"
    if text.isdigit() and int(text) >= 1:
        return str(int(text))
    return None


def _parse_header(header: str | None) -> tuple[str, str] | JSONResponse | None:
    """Parse X-Tomato-Prompt as name@active or name@<version>. Blank is absent.

    Used by: select_prompt. A header wins over the body and over the pinned prompt.
    Changing this: ignores the header or accepts a name the registry cannot store.
    The name must match the prompt name rule.
    Test: `uv run pytest tests/test_prompts.py::test_missing_prompt_is_rejected_before_a_provider`.
    """
    if header is None or not header.strip():
        return None
    text = header.strip()
    if text.count("@") != 1:
        return _invalid("Prompt reference is invalid")
    name, version = text.split("@", 1)
    name = name.strip()
    if not NAME_RE.fullmatch(name):
        return _invalid("Prompt reference is invalid")
    token = _version_token(version.strip())
    if token is None:
        return _invalid("Prompt reference is invalid")
    return name, token


def _parse_body_prompt(raw: object) -> tuple[str | None, str | None, dict[str, object]] | JSONResponse:
    """Read prompt.name, prompt.version, and prompt.variables from the JSON body.

    Used by: select_prompt. A missing name means the object only carries variables.
    Changing this: forwards a client prompt object as a provider field, or rejects a body
    that only sends variables for the header. An unknown placeholder is not an error.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    if not isinstance(raw, dict):
        return _invalid("Prompt reference is invalid")
    variables = raw.get("variables", {})
    if variables is None:
        variables = {}
    if not isinstance(variables, dict) or any(not isinstance(key, str) for key in variables):
        return _invalid("Prompt reference is invalid")
    if "name" not in raw or raw.get("name") is None:
        return None, None, dict(variables)
    name = raw.get("name")
    if not isinstance(name, str) or not NAME_RE.fullmatch(name):
        return _invalid("Prompt reference is invalid")
    token = _version_token(raw.get("version", "active"))
    if token is None:
        return _invalid("Prompt reference is invalid")
    return name, token, dict(variables)


def select_prompt(
    body: dict[str, object],
    team: TeamKey,
    header: str | None,
) -> PromptChoice | JSONResponse | None:
    """Choose the prompt for this request. None means the client did not ask for one.

    Used by: apply_prompt. The header wins, then the body name, then the pinned prompt
    when model is auto.
    Changing this: renders a prompt the client did not name, or skips a pinned prompt on
    an auto request. A bad reference is 400 and does not fall through.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart tests/test_prompts.py::test_auto_uses_the_pinned_prompt`.
    """
    raw = body.get("prompt")
    variables: dict[str, object] = {}
    body_name: str | None = None
    body_version: str | None = None
    if "prompt" in body:
        parsed = _parse_body_prompt(raw)
        if isinstance(parsed, JSONResponse):
            return parsed
        body_name, body_version, variables = parsed
    header_parsed = _parse_header(header)
    if isinstance(header_parsed, JSONResponse):
        return header_parsed
    if header_parsed is not None:
        name, version = header_parsed
        return PromptChoice(name, version, variables)
    if body_name is not None and body_version is not None:
        return PromptChoice(body_name, body_version, variables)
    pinned = team.pinned_prompt.strip()
    if body.get("model") == "auto" and pinned:
        if not NAME_RE.fullmatch(pinned):
            return _invalid("Prompt reference is invalid")
        return PromptChoice(pinned, "active", variables)
    return None


def _template(snapshot: dict[str, object], version: str) -> str | None:
    """Return the template for active or for an explicit version number.

    Used by: apply_prompt after the snapshot loads.
    Changing this: serves a draft when the caller said active, or hides a draft the eval
    runner addresses by number. A missing version returns None.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    versions = snapshot.get("versions")
    if not isinstance(versions, dict):
        return None
    token = version
    if token == "active":
        token_active = _version_token(snapshot.get("active"))
        if token_active is None or token_active == "active":
            return None
        token = token_active
    row = versions.get(token)
    if not isinstance(row, dict):
        return None
    template = row.get("template")
    if not isinstance(template, str):
        return None
    return template


async def apply_prompt(
    body: dict[str, object],
    team: TeamKey,
    header: str | None,
) -> JSONResponse | None:
    """Render the chosen template into body messages. Return an error, or None when applied.

    Used by: gateway.chat.chat_completions after validation and before the budget reserve.
    Changing this: calls a provider without the system prompt, or reserves tokens for the
    client text only. A missing explicit prompt is 400 prompt_not_found. No prompt request
    leaves the body unchanged.
    Test: `uv run pytest tests/test_prompts.py`.
    """
    choice = select_prompt(body, team, header)
    if isinstance(choice, JSONResponse) or choice is None:
        return choice
    try:
        snapshot = await load_prompt(choice.name)
    except Exception as exc:
        log.warning("prompt load failed name=%s (%s)", choice.name, exc.__class__.__name__)
        return error_response(503, "Prompt store unavailable", "server_error", "prompt_unavailable")
    if snapshot is None:
        return error_response(400, "Prompt not found", "invalid_request_error", "prompt_not_found")
    template = _template(snapshot, choice.version)
    if template is None:
        return error_response(400, "Prompt not found", "invalid_request_error", "prompt_not_found")
    messages = body.get("messages")
    if not isinstance(messages, list):
        return error_response(400, "messages is required", "invalid_request_error", "missing_messages")
    rendered = render_template(template, choice.variables)
    body["messages"] = install_system(messages, rendered)
    return None
