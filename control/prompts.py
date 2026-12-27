"""Prompt registry and eval job records. These routes are not judge hooks.

POST /api/eval/team stays in control.hooks and still depends on TOMATO_EVAL_HOOKS.
Promoting a version updates Postgres and the Redis prompt snapshot together.
"""

from __future__ import annotations

import asyncio
import logging
import os
import uuid
from decimal import Decimal
from typing import Any

import psycopg
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from psycopg.errors import UniqueViolation
from psycopg.types.json import Json
from pydantic import BaseModel, Field

from shared.errors import error_response
from shared.prompts import NAME_RE, load_prompt, load_prompt_postgres, publish_prompt
from shared.judge_view import sanitize, viewer_active

log = logging.getLogger("control.prompts")

router = APIRouter()


class PromptIn(BaseModel):
    """Body for POST /api/prompts. status defaults to active. response_schema is stored only.

    Used by: create_prompt. A name must match the prompt name rule. template cannot be empty.
    Changing this: rejects a body the registry should accept, or stores a status other than
    draft or active. The schema is not enforced on completions.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """

    name: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")
    template: str = Field(min_length=1)
    status: str = Field(default="active", pattern="^(draft|active)$")
    response_schema: dict[str, Any] | None = None


class VersionIn(BaseModel):
    """Body for a new draft version. The next version number is assigned by the database.

    Used by: create_version. status is always draft, so the field is not accepted here.
    Changing this: lets a caller activate a version without the promote route. Promote is
    the only way a later version becomes active.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """

    template: str = Field(min_length=1)
    response_schema: dict[str, Any] | None = None


class PromoteIn(BaseModel):
    """Body for promote: the version number that should become the only active row.

    Used by: promote. version is at least 1.
    Changing this: accepts a missing version or promotes every draft. One prompt has one
    active version.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """

    version: int = Field(ge=1)


class CaseIn(BaseModel):
    """One eval case. expected is an exact-match string. Null means the runner asks a judge.

    Used by: DatasetIn. variables fill the prompt template.
    Changing this: requires expected when the runner should judge, or drops the variables
    the template needs.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """

    variables: dict[str, Any] = Field(default_factory=dict)
    expected: str | None = None


class DatasetIn(BaseModel):
    """Body for POST /api/eval/datasets. At least one case is required.

    Used by: create_dataset.
    Changing this: stores a dataset the runner cannot score, or rejects a one-case set.
    The runner reads cases in position order.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """

    name: str = Field(min_length=1, max_length=200)
    cases: list[CaseIn] = Field(min_length=1)


class RunIn(BaseModel):
    """Body for POST /api/eval/runs. The route records the job. It does not call a provider.

    Used by: create_run. The eval runner claims pending rows and calls the gateway.
    Changing this: starts the provider calls inside the control process, or accepts a
    version the prompt does not have.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """

    dataset_id: uuid.UUID
    prompt: str = Field(pattern=r"^[A-Za-z][A-Za-z0-9_-]{0,63}$")
    version_a: int = Field(ge=1)
    version_b: int = Field(ge=1)
    model_a: str = Field(min_length=1)
    model_b: str = Field(min_length=1)


def _store_failed(code: str) -> JSONResponse:
    """Return 503 for a database or Redis snapshot failure. The body does not include SQL text.

    Used by: the prompt and eval routes.
    Changing this: returns a 200 after a failed promote, so the next gateway call keeps the
    old template. The code tells the caller which write failed.
    Test: `uv run pytest tests/test_prompts.py`.
    """
    return error_response(503, "Could not store the prompt record", "server_error", code)


def _not_found(code: str) -> JSONResponse:
    """Return 404 with an OpenAI-shaped error body.

    Used by: reads and promotes when the prompt, version, dataset, or run is missing.
    Changing this: makes a missing prompt look like a gateway validation error. The status
    stays 404.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    return error_response(404, "Prompt not found", "invalid_request_error", code)


def _insert_prompt(body: PromptIn) -> dict[str, object]:
    """Insert a prompt and version 1. Raise UniqueViolation when the name exists.

    Used by: create_prompt, through asyncio.to_thread.
    Changing this: leaves a prompt without a version, or activates a second version. The
    first version uses the status from the body.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    prompt_id = uuid.uuid4()
    version_id = uuid.uuid4()
    schema = None if body.response_schema is None else Json(body.response_schema)
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        with conn.transaction():
            conn.execute(
                "INSERT INTO prompts (id, name) VALUES (%s, %s)",
                (prompt_id, body.name),
            )
            conn.execute(
                """
                INSERT INTO prompt_versions (id, prompt_id, version, template, status, response_schema)
                VALUES (%s, %s, 1, %s, %s, %s)
                """,
                (version_id, prompt_id, body.template, body.status, schema),
            )
    log.info("prompt created name=%s status=%s", body.name, body.status)
    return {"name": body.name, "version": 1, "status": body.status}


def _insert_version(name: str, body: VersionIn) -> dict[str, object] | None:
    """Insert the next draft version. Return None when the prompt name does not exist.

    Used by: create_version, through asyncio.to_thread.
    Changing this: creates an active version without promote, or reuses a version number.
    The prompt row is locked for the insert.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    schema = None if body.response_schema is None else Json(body.response_schema)
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        with conn.transaction():
            row = conn.execute(
                "SELECT id FROM prompts WHERE name = %s FOR UPDATE",
                (name,),
            ).fetchone()
            if row is None:
                return None
            prompt_id = row[0]
            current = conn.execute(
                "SELECT COALESCE(MAX(version), 0) FROM prompt_versions WHERE prompt_id = %s",
                (prompt_id,),
            ).fetchone()
            version = int(current[0]) + 1
            conn.execute(
                """
                INSERT INTO prompt_versions (id, prompt_id, version, template, status, response_schema)
                VALUES (%s, %s, %s, %s, 'draft', %s)
                """,
                (uuid.uuid4(), prompt_id, version, body.template, schema),
            )
    log.info("prompt version created name=%s version=%s", name, version)
    return {"name": name, "version": version, "status": "draft"}


def _promote(name: str, version: int) -> bool:
    """Make one version active and demote the previous active row. Return False if it is missing.

    Used by: promote, through asyncio.to_thread.
    Changing this: leaves two active versions, which the partial unique index rejects, or
    promotes a version on a different prompt. The previous active row becomes draft.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        with conn.transaction():
            row = conn.execute(
                "SELECT id FROM prompts WHERE name = %s FOR UPDATE",
                (name,),
            ).fetchone()
            if row is None:
                return False
            prompt_id = row[0]
            found = conn.execute(
                "SELECT 1 FROM prompt_versions WHERE prompt_id = %s AND version = %s",
                (prompt_id, version),
            ).fetchone()
            if found is None:
                return False
            conn.execute(
                """
                UPDATE prompt_versions
                SET status = 'draft'
                WHERE prompt_id = %s AND status = 'active' AND version <> %s
                """,
                (prompt_id, version),
            )
            conn.execute(
                """
                UPDATE prompt_versions
                SET status = 'active'
                WHERE prompt_id = %s AND version = %s
                """,
                (prompt_id, version),
            )
    log.info("prompt promoted name=%s version=%s", name, version)
    return True


def _version_list(snapshot: dict[str, object]) -> list[dict[str, object]]:
    """Turn the snapshot versions map into a list sorted by version number.

    Used by: get_prompt.
    Changing this: hides a draft or changes the field names the caller reads. The gateway
    still uses the Redis map, not this list.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    versions = snapshot.get("versions")
    if not isinstance(versions, dict):
        return []
    rows: list[dict[str, object]] = []
    for key, value in versions.items():
        if not isinstance(value, dict):
            continue
        rows.append(
            {
                "version": int(key),
                "status": value.get("status"),
                "template": value.get("template"),
                "response_schema": value.get("response_schema"),
            }
        )
    rows.sort(key=lambda item: int(item["version"]))
    return rows


def _insert_dataset(body: DatasetIn) -> dict[str, object]:
    """Insert a dataset and its cases in order. Return the id and the case count.

    Used by: create_dataset, through asyncio.to_thread.
    Changing this: stores cases in a different order than the request, so the runner
    scores the wrong expected text. expected may be null.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    dataset_id = uuid.uuid4()
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        with conn.transaction():
            conn.execute(
                "INSERT INTO eval_datasets (id, name) VALUES (%s, %s)",
                (dataset_id, body.name),
            )
            for position, case in enumerate(body.cases):
                conn.execute(
                    """
                    INSERT INTO eval_cases (id, dataset_id, position, variables, expected)
                    VALUES (%s, %s, %s, %s, %s)
                    """,
                    (uuid.uuid4(), dataset_id, position, Json(case.variables), case.expected),
                )
    log.info("eval dataset created id=%s cases=%s", dataset_id, len(body.cases))
    return {"id": str(dataset_id), "name": body.name, "cases": len(body.cases)}


def _insert_run(body: RunIn, judge_mock: bool = False) -> tuple[str, str]:
    """Insert a pending eval run. Return (ok, id), (dataset, ""), or (prompt, "").

    Used by: create_run, through asyncio.to_thread.
    Changing this: queues a run whose versions do not exist, or starts the run in the
    control process. The runner claims rows whose status is pending.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        with conn.transaction():
            dataset = conn.execute(
                "SELECT 1 FROM eval_datasets WHERE id = %s",
                (body.dataset_id,),
            ).fetchone()
            if dataset is None:
                return "dataset", ""
            found = conn.execute(
                """
                SELECT v.version
                FROM prompts p
                JOIN prompt_versions v ON v.prompt_id = p.id
                WHERE p.name = %s AND v.version IN (%s, %s)
                """,
                (body.prompt, body.version_a, body.version_b),
            ).fetchall()
            have = {int(row[0]) for row in found}
            if body.version_a not in have or body.version_b not in have:
                return "prompt", ""
            run_id = uuid.uuid4()
            conn.execute(
                """
                INSERT INTO eval_runs (
                    id, dataset_id, prompt_name, version_a, version_b, model_a, model_b, status,
                    judge_mock
                )
                VALUES (%s, %s, %s, %s, %s, %s, %s, 'pending', %s)
                """,
                (
                    run_id,
                    body.dataset_id,
                    body.prompt,
                    body.version_a,
                    body.version_b,
                    body.model_a,
                    body.model_b,
                    judge_mock,
                ),
            )
    log.info("eval run queued id=%s prompt=%s", run_id, body.prompt)
    return "ok", str(run_id)


def _run_view(run_id: uuid.UUID) -> dict[str, object] | None:
    """Return one run and its comparison rows. Return None when the id does not exist.

    Used by: get_run.
    Changing this: hides a version or a model from the comparison the demo stores.
    Accuracy, mean latency, and total rupees are the stored aggregates.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3) as conn:
        row = conn.execute(
            """
            SELECT id::text, status, prompt_name, version_a, version_b, model_a, model_b
            FROM eval_runs
            WHERE id = %s
            """,
            (run_id,),
        ).fetchone()
        if row is None:
            return None
        comparisons = conn.execute(
            """
            SELECT version, model, accuracy, mean_latency_ms, total_inr
            FROM eval_comparisons
            WHERE run_id = %s
            ORDER BY version, model
            """,
            (run_id,),
        ).fetchall()
    return {
        "id": row[0],
        "status": row[1],
        "prompt": row[2],
        "version_a": int(row[3]),
        "version_b": int(row[4]),
        "model_a": row[5],
        "model_b": row[6],
        "comparison": [
            {
                "version": int(item[0]),
                "model": item[1],
                "accuracy": format(Decimal(item[2]), "f"),
                "mean_latency_ms": format(Decimal(item[3]), "f"),
                "total_inr": format(Decimal(item[4]), "f"),
            }
            for item in comparisons
        ],
    }


async def _publish(name: str) -> JSONResponse | None:
    """Refresh the Redis prompt snapshot. Return 503 when Redis or Postgres cannot.

    Used by: create_prompt, create_version, and promote after the SQL commit.
    Changing this: returns 200 while Redis still holds the previous template. The gateway
    reads that key before Postgres.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    try:
        await publish_prompt(name)
    except Exception as exc:
        log.warning("prompt snapshot failed name=%s (%s)", name, exc.__class__.__name__)
        return _store_failed("prompt_snapshot_failed")
    return None


def _known_name(name: str) -> JSONResponse | None:
    """Return 400 when the path name is not a prompt name. Return None when it is.

    Used by: the prompt routes that take a name from the path.
    Changing this: looks up an illegal name and turns a check failure into a 503.
    Test: `uv run pytest tests/test_prompts.py::test_missing_prompt_is_rejected_before_a_provider`.
    """
    if not NAME_RE.fullmatch(name):
        return error_response(400, "Prompt reference is invalid", "invalid_request_error", "invalid_prompt")
    return None


@router.post("/api/prompts")
async def create_prompt(body: PromptIn) -> JSONResponse:
    """Create a prompt and version 1, then publish the Redis snapshot.

    Used by: the control app. A duplicate name is 409 prompt_exists.
    Changing this: skips the snapshot, so the gateway does not see the new prompt until a
    later publish. The plaintext of a team key is not involved.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    try:
        created = await asyncio.to_thread(_insert_prompt, body)
    except UniqueViolation:
        return error_response(409, "Prompt already exists", "invalid_request_error", "prompt_exists")
    except Exception as exc:
        log.warning("prompt create failed (%s)", exc.__class__.__name__)
        return _store_failed("prompt_store_failed")
    failed = await _publish(body.name)
    if failed is not None:
        return failed
    return JSONResponse(created)


@router.post("/api/prompts/{name}/versions")
async def create_version(name: str, body: VersionIn) -> JSONResponse:
    """Add the next draft version and publish the snapshot, including that draft.

    Used by: the control app. The eval runner addresses the draft by number before promote.
    Changing this: hides the draft from Redis, so a version number is prompt_not_found, or
    activates it immediately.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    invalid = _known_name(name)
    if invalid is not None:
        return invalid
    try:
        created = await asyncio.to_thread(_insert_version, name, body)
    except Exception as exc:
        log.warning("prompt version failed (%s)", exc.__class__.__name__)
        return _store_failed("prompt_store_failed")
    if created is None:
        return _not_found("prompt_not_found")
    failed = await _publish(name)
    if failed is not None:
        return failed
    return JSONResponse(created)


@router.post("/api/prompts/{name}/promote")
async def promote(name: str, body: PromoteIn) -> JSONResponse:
    """Flip the active version and replace the Redis snapshot in this handler.

    Used by: the control app. The next gateway call sees the new template without a restart.
    Changing this: updates Postgres only. A gateway that still has the old snapshot keeps
    rendering the previous version.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    invalid = _known_name(name)
    if invalid is not None:
        return invalid
    try:
        found = await asyncio.to_thread(_promote, name, body.version)
    except Exception as exc:
        log.warning("prompt promote failed (%s)", exc.__class__.__name__)
        return _store_failed("prompt_store_failed")
    if not found:
        return _not_found("prompt_not_found")
    failed = await _publish(name)
    if failed is not None:
        return failed
    return JSONResponse({"name": name, "active": body.version})


@router.get("/api/prompts/{name}")
async def get_prompt(name: str) -> JSONResponse:
    """Return the active version and every stored version. Redis is read first.

    Used by: the control app.
    Changing this: shows a template the gateway will not render, or skips drafts. A missing
    name is 404 prompt_not_found.
    Test: `uv run pytest tests/test_prompts.py::test_promote_is_visible_without_a_restart`.
    """
    invalid = _known_name(name)
    if invalid is not None:
        return invalid
    try:
        if viewer_active():
            # Read directly so a judge request does not populate the Redis cache.
            snapshot = await asyncio.to_thread(load_prompt_postgres, name)
        else:
            snapshot = await load_prompt(name)
    except Exception as exc:
        log.warning("prompt read failed (%s)", exc.__class__.__name__)
        return _store_failed("prompt_store_failed")
    if snapshot is None:
        return _not_found("prompt_not_found")
    result = {
        "name": snapshot.get("name") or name,
        "active": snapshot.get("active"),
        "versions": _version_list(snapshot),
    }
    return JSONResponse(sanitize(result) if viewer_active() else result)


@router.post("/api/eval/datasets")
async def create_dataset(body: DatasetIn) -> JSONResponse:
    """Store an eval dataset. This route does not check TOMATO_EVAL_HOOKS.

    Used by: the control app. Caddy already sends /api/eval/* to this process.
    Changing this: mixes datasets with the judge hook that mints team keys. The hook stays
    on POST /api/eval/team.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    try:
        created = await asyncio.to_thread(_insert_dataset, body)
    except Exception as exc:
        log.warning("eval dataset failed (%s)", exc.__class__.__name__)
        return _store_failed("dataset_store_failed")
    return JSONResponse(created)


@router.post("/api/eval/runs")
async def create_run(body: RunIn, request: Request) -> JSONResponse:
    """Queue a pending comparison. The runner calls the gateway later.

    Used by: the control app. A missing dataset or version is 404.
    Changing this: calls providers from the control plane, or reuses a judge team key.
    The runner has its own team.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    from shared.security import is_judge

    judge_mock = is_judge(request.headers)
    if "x-tomato-judge-token" in request.headers and not judge_mock:
        return error_response(401, "Invalid verification token", "invalid_request_error",
                              "invalid_judge_token")
    try:
        kind, run_id = await asyncio.to_thread(_insert_run, body, judge_mock)
    except Exception as exc:
        log.warning("eval run create failed (%s)", exc.__class__.__name__)
        return _store_failed("run_store_failed")
    if kind == "dataset":
        return error_response(404, "Dataset not found", "invalid_request_error", "dataset_not_found")
    if kind != "ok":
        return _not_found("prompt_not_found")
    from shared.wakeup import notify

    notify("evals")
    return JSONResponse({"id": run_id, "status": "pending"})


@router.get("/api/eval/runs/{run_id}")
async def get_run(run_id: str) -> JSONResponse:
    """Return the run status and the stored comparison. Pending runs have an empty comparison.

    Used by: the control app, after the eval runner has executed the run.
    Changing this: computes the comparison from traces instead of the stored rows, or hides
    a model. The runner writes those rows.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    try:
        parsed = uuid.UUID(run_id)
    except ValueError:
        return error_response(400, "Run id is invalid", "invalid_request_error", "invalid_run")
    try:
        view = await asyncio.to_thread(_run_view, parsed)
    except Exception as exc:
        log.warning("eval run read failed (%s)", exc.__class__.__name__)
        return _store_failed("run_store_failed")
    if view is None:
        return error_response(404, "Run not found", "invalid_request_error", "run_not_found")
    return JSONResponse(sanitize(view) if viewer_active() else view)
