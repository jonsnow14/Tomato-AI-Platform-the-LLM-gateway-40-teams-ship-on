"""Compare two prompt versions on two models by calling the gateway.

The runner uses the tomato-eval-runner team. Judge teams from POST /api/eval/team
are not reused. Accuracy is an exact match on expected. A missing expected value
is scored with a yes/no judge prompt. After a finished run the best score for
each provider is written to Redis hash quality:rank.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
import uuid
from decimal import Decimal

import httpx
import psycopg
from redis.asyncio import Redis

from gateway.app import app as gateway_app
from shared.auth import write_snapshot
from shared.keys import generate_key, hash_key
from shared.providers import Provider, load_providers
from shared.traces import inr_for

log = logging.getLogger("eval-runner")

RUNNER_NAME = "tomato-eval-runner"
RUNNER_KEY = "eval:runner:api_key"
RUNNER_BUDGET_INR = Decimal("100000")
RUNNER_BUDGET_TOKENS = 100_000_000
RUNNER_RPM = 10_000
JUDGE_SYSTEM = "Reply with yes or no only."


def quality_score(accuracy: Decimal, mean_latency_ms: Decimal) -> Decimal:
    """Rank a comparison. Higher accuracy wins. The same accuracy prefers lower latency.

    Used by: write_quality_ranks, which stores the best score per provider.
    Changing this: lets a fast wrong answer outrank an accurate one, or reverses the
    latency tie break. The gateway reads the stored score with higher first.
    Test: `uv run pytest tests/test_prompts.py::test_quality_score_prefers_accuracy_then_latency`.
    """
    return accuracy * Decimal(1_000_000) - mean_latency_ms


def _redis() -> Redis:
    """Open a Redis client for one eval command.

    Used by: ensure_runner_key and write_quality_ranks.
    Changing this: shares one asyncio client across loops, or writes the runner key with
    a TTL so the plaintext disappears. The runner key has no TTL.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    return Redis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)


def _provider_for(model_id: str) -> Provider | None:
    """Return the catalog provider that lists this model id.

    Used by: listed_model, cost_inr, and write_quality_ranks.
    Changing this: sends a known id as auto, or prices a model with another vendor's rate.
    An id no provider lists has no rank update.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    for provider in load_providers():
        if model_id in provider.model_ids():
            return provider
    return None


def listed_model(model_id: str) -> str:
    """Return the model id when a provider lists it. Otherwise return auto.

    Used by: score_cases, before the gateway call.
    Changing this: sends another vendor's model id to the gateway. The gateway would then
    pin the wrong provider or reject the body.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    if _provider_for(model_id) is None:
        return "auto"
    return model_id


def case_user_text(variables: dict[str, object]) -> str:
    """Return the user turn. A string variable named input is that turn. Otherwise use a fixed line.

    Used by: score_cases. The template is rendered by the gateway from prompt.variables.
    Changing this: puts the expected answer in the user turn, or sends an empty message list.
    The fixed line is only a user message so the provider accepts the request.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    raw = variables.get("input")
    if isinstance(raw, str) and raw.strip():
        return raw
    return "Respond now."


def assistant_text(payload: dict[str, object]) -> str:
    """Read the assistant content from a non-streaming completion. A list of text parts is joined.

    Used by: score_cases and the judge call.
    Changing this: scores an empty answer when the provider returned text, so exact match
    fails. Tool-call content is not the answer.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], dict):
        return ""
    message = choices[0].get("message")
    if not isinstance(message, dict):
        return ""
    content = message.get("content")
    if isinstance(content, str):
        return content
    if isinstance(content, list):
        parts: list[str] = []
        for part in content:
            if isinstance(part, str):
                parts.append(part)
            elif isinstance(part, dict) and isinstance(part.get("text"), str):
                parts.append(str(part["text"]))
        return "".join(parts)
    return ""


def _as_int(value: object) -> int:
    """Return a non-negative int, or 0 when the value is not a number.

    Used by: score_cases for usage token counts.
    Changing this: prices a negative token count or drops provider usage. A missing usage
    field stays 0 and the rupee cost is 0.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    if isinstance(value, bool) or value is None:
        return 0
    try:
        number = int(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return 0
    return max(0, number)


def cost_inr(model_id: str, prompt_tokens: int, completion_tokens: int) -> Decimal:
    """Price token counts with the same rupee formula the trace uses.

    Used by: score_cases after a gateway response.
    Changing this: stores a different total than the dashboard for the same usage. An
    unlisted model costs 0. The formula is shared.traces.inr_for.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    provider = _provider_for(model_id)
    if provider is None:
        return Decimal("0")
    return Decimal(inr_for(provider, model_id, prompt_tokens, completion_tokens))


def _parse_uuid(value: str) -> uuid.UUID | None:
    """Return a UUID or None when the text is not one.

    Used by: claim_run and run_view.
    Changing this: accepts a non-UUID and the SQL cast fails, or rejects a real run id.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    try:
        return uuid.UUID(value)
    except (TypeError, ValueError):
        return None


def _connect() -> psycopg.Connection:
    """Open a Postgres connection from DATABASE_URL.

    Used by: the sync SQL helpers in this module.
    Changing this: points the runner at the wrong database. connect_timeout stays short so
    a dead database fails the run instead of hanging the loop.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=3)


def lookup_runner(plaintext: str) -> dict[str, object] | None:
    """Return the Redis auth snapshot for this plaintext key when it belongs to the runner team.

    Used by: ensure_runner_key. A key for a judge team is ignored.
    Changing this: reuses a POST /api/eval/team key for scored runs. The team name must be
    tomato-eval-runner. The plaintext is not logged.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    with _connect() as conn:
        row = conn.execute(
            """
            SELECT k.id::text, k.team_id::text, k.rpm, t.policy, t.blocked_topics,
                   t.budget_inr::text, t.budget_tokens, COALESCE(t.pinned_prompt, ''),
                   t.cache_enabled, t.cache_ttl_seconds, t.cache_threshold::text
            FROM api_keys k
            JOIN teams t ON t.id = k.team_id
            WHERE k.key_hash = %s AND k.revoked_at IS NULL AND t.name = %s
            """,
            (hash_key(plaintext), RUNNER_NAME),
        ).fetchone()
    if row is None:
        return None
    topics = list(row[4] or [])
    return {
        "team_id": row[1],
        "key_id": row[0],
        "rpm": int(row[2]),
        "policy": row[3],
        "blocked_topics": topics,
        "budget_inr": row[5],
        "budget_tokens": int(row[6]),
        "budget_refill": False,
        "pinned_prompt": row[7] or "",
        "cache_enabled": row[8],
        "cache_ttl_seconds": row[9],
        "cache_threshold": row[10],
    }


def mint_runner() -> tuple[str, dict[str, object]]:
    """Create the runner team if needed and one new API key. Return the plaintext and snapshot.

    Used by: ensure_runner_key when Redis has no key for this database.
    Changing this: gives the runner a small budget or turns refill on. The budget does not
    refill. The plaintext is stored in Redis by the caller and is not logged here.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    plaintext = generate_key()
    key_hash = hash_key(plaintext)
    key_id = uuid.uuid4()
    with _connect() as conn:
        with conn.transaction():
            existing = conn.execute(
                "SELECT id FROM teams WHERE name = %s ORDER BY created_at LIMIT 1",
                (RUNNER_NAME,),
            ).fetchone()
            if existing is None:
                team_id = uuid.uuid4()
                conn.execute(
                    """
                    INSERT INTO teams (
                        id, name, rpm, budget_inr, budget_tokens, blocked_topics, policy
                    )
                    VALUES (%s, %s, %s, %s, %s, '{}', 'best_quality')
                    """,
                    (team_id, RUNNER_NAME, RUNNER_RPM, RUNNER_BUDGET_INR, RUNNER_BUDGET_TOKENS),
                )
            else:
                team_id = existing[0]
            conn.execute(
                """
                INSERT INTO api_keys (id, team_id, key_hash, rpm)
                VALUES (%s, %s, %s, %s)
                """,
                (key_id, team_id, key_hash, RUNNER_RPM),
            )
    snapshot = {
        "team_id": str(team_id),
        "key_id": str(key_id),
        "rpm": RUNNER_RPM,
        "policy": "best_quality",
        "blocked_topics": [],
        "budget_inr": str(RUNNER_BUDGET_INR),
        "budget_tokens": RUNNER_BUDGET_TOKENS,
        "budget_refill": False,
        "pinned_prompt": "",
        "cache_enabled": True,
        "cache_ttl_seconds": 600,
        "cache_threshold": "0.97",
    }
    log.info("eval runner team ready team=%s", team_id)
    return plaintext, snapshot


async def ensure_runner_key() -> tuple[str, str]:
    """Return the runner plaintext key and team id. Reuse it only when this database has that team.

    Used by: finish, before any scored gateway call.
    Changing this: reads a judge team's key or drops the Redis copy. The Redis key
    eval:runner:api_key has no TTL. The plaintext is not logged.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    client = _redis()
    try:
        existing = await client.get(RUNNER_KEY)
        if isinstance(existing, str) and existing:
            snapshot = await asyncio.to_thread(lookup_runner, existing)
            if snapshot is not None:
                await write_snapshot(hash_key(existing), snapshot)
                await client.set(RUNNER_KEY, existing)
                return existing, str(snapshot["team_id"])
        plaintext, snapshot = await asyncio.to_thread(mint_runner)
        await client.set(RUNNER_KEY, plaintext)
        await write_snapshot(hash_key(plaintext), snapshot)
        return plaintext, str(snapshot["team_id"])
    finally:
        await client.aclose()


def claim_run(run_id: str | None) -> dict[str, object] | None:
    """Mark one pending run as running and return it. None claims the oldest pending row.

    Used by: execute_run and run_forever. A row that is not pending is left unchanged.
    Changing this: scores the same run twice, or skips a pending row. The row lock is
    released when the transaction commits.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    with _connect() as conn:
        with conn.transaction():
            if run_id is None:
                row = conn.execute(
                    """
                    SELECT id::text, dataset_id::text, prompt_name, version_a, version_b,
                           model_a, model_b
                    FROM eval_runs
                    WHERE status = 'pending'
                    ORDER BY created_at
                    FOR UPDATE SKIP LOCKED
                    LIMIT 1
                    """
                ).fetchone()
            else:
                parsed = _parse_uuid(run_id)
                if parsed is None:
                    return None
                selected = conn.execute(
                    """
                    SELECT id::text, dataset_id::text, prompt_name, version_a, version_b,
                           model_a, model_b, status
                    FROM eval_runs
                    WHERE id = %s
                    FOR UPDATE
                    """,
                    (parsed,),
                ).fetchone()
                if selected is None or selected[7] != "pending":
                    return None
                row = selected[:7]
            if row is None:
                return None
            conn.execute(
                "UPDATE eval_runs SET status = 'running' WHERE id = %s::uuid",
                (row[0],),
            )
    return {
        "id": row[0],
        "dataset_id": row[1],
        "prompt_name": row[2],
        "version_a": int(row[3]),
        "version_b": int(row[4]),
        "model_a": row[5],
        "model_b": row[6],
    }


def load_cases(dataset_id: str) -> list[dict[str, object]]:
    """Return dataset cases in position order.

    Used by: finish, after the run is claimed.
    Changing this: scores cases in a different order or drops variables. expected may be null.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT id::text, variables, expected
            FROM eval_cases
            WHERE dataset_id = %s::uuid
            ORDER BY position
            """,
            (dataset_id,),
        ).fetchall()
    cases: list[dict[str, object]] = []
    for case_id, variables, expected in rows:
        if isinstance(variables, str):
            try:
                variables = json.loads(variables)
            except json.JSONDecodeError:
                variables = {}
        if not isinstance(variables, dict):
            variables = {}
        cases.append({"id": case_id, "variables": variables, "expected": expected})
    return cases


def pairs_for(row: dict[str, object]) -> list[tuple[int, str]]:
    """Return each version and model pair once, version A with both models, then version B.

    Used by: score_cases.
    Changing this: drops a model from the comparison or inserts a duplicate result row.
    The unique key is run, case, version, and model.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    ordered: list[tuple[int, str]] = []
    versions = (int(row["version_a"]), int(row["version_b"]))
    models = (str(row["model_a"]), str(row["model_b"]))
    for version in versions:
        for model in models:
            pair = (version, model)
            if pair not in ordered:
                ordered.append(pair)
    return ordered


def open_client() -> tuple[httpx.AsyncClient, str]:
    """Open an HTTP client for the gateway. GATEWAY_URL selects a real origin. Otherwise use the app.

    Used by: score_cases. Tests leave GATEWAY_URL unset and call the in-process gateway.
    Changing this: calls a provider directly and skips budgets and traces. The path is
    /v1/chat/completions on either client.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    base = os.environ.get("GATEWAY_URL", "").strip()
    if base:
        client = httpx.AsyncClient(base_url=base.rstrip("/"), timeout=120.0)
    else:
        transport = httpx.ASGITransport(app=gateway_app)
        client = httpx.AsyncClient(transport=transport, base_url="http://gateway", timeout=120.0)
    return client, "/v1/chat/completions"


async def post_completion(
    client: httpx.AsyncClient,
    path: str,
    api_key: str,
    body: dict[str, object],
    prompt_header: str | None,
) -> tuple[int, dict[str, object] | None, int]:
    """POST one completion. Return the status, a JSON object when the body is one, and latency ms.

    Used by: score_cases and the judge call. The API key is sent as a bearer token and not logged.
    Changing this: drops the prompt header, so both versions render the active template, or
    records latency from somewhere other than this call.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    from shared.providers import judge_mode

    from shared.demo import PREFIX

    headers = {"Authorization": f"Bearer {api_key}"}
    if judge_mode.get() and not api_key.startswith(PREFIX):
        headers["X-Tomato-Judge-Token"] = os.environ.get("TOMATO_JUDGE_TOKEN", "")
    if prompt_header:
        headers["X-Tomato-Prompt"] = prompt_header
    started = time.perf_counter()
    response = await client.post(path, json=body, headers=headers)
    latency_ms = max(0, int((time.perf_counter() - started) * 1000))
    payload: dict[str, object] | None = None
    try:
        loaded = response.json()
    except Exception:
        loaded = None
    if isinstance(loaded, dict):
        payload = loaded
    return response.status_code, payload, latency_ms


async def judge_yes(
    client: httpx.AsyncClient,
    path: str,
    api_key: str,
    answer: str,
) -> bool:
    """Ask the gateway whether the answer is acceptable. True when the reply starts with yes.

    Used by: score_cases when the case has no expected text.
    Changing this: scores a missing expected value as an exact match against empty text.
    The judge request does not send X-Tomato-Prompt, so the case template is not applied.
    Test: `uv run pytest tests/test_prompts.py::test_a_missing_expected_uses_the_judge_prompt`.
    """
    body = {
        "model": "auto",
        "messages": [
            {"role": "system", "content": JUDGE_SYSTEM},
            {"role": "user", "content": "Is this answer acceptable?\n" + answer},
        ],
    }
    status, payload, _latency = await post_completion(client, path, api_key, body, None)
    if status != 200 or payload is None:
        raise RuntimeError(f"gateway status {status}")
    return assistant_text(payload).strip().lower().startswith("yes")


async def score_cases(
    row: dict[str, object],
    cases: list[dict[str, object]],
    api_key: str,
) -> list[dict[str, object]]:
    """Call the gateway once per case, version, and model. Raise when a call is not 200.

    Used by: finish.
    Changing this: scores outside the gateway, so budgets and traces do not apply. A non-200
    fails the run. The requested model id is what the comparison stores.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    client, path = open_client()
    scores: list[dict[str, object]] = []
    try:
        for case in cases:
            variables = case["variables"]
            if not isinstance(variables, dict):
                variables = {}
            expected = case["expected"]
            for version, model in pairs_for(row):
                body = {
                    "model": listed_model(model),
                    "messages": [{"role": "user", "content": case_user_text(variables)}],
                    "prompt": {"variables": variables},
                }
                header = f"{row['prompt_name']}@{version}"
                status, payload, latency_ms = await post_completion(client, path, api_key, body, header)
                if status != 200 or payload is None:
                    raise RuntimeError(f"gateway status {status}")
                answer = assistant_text(payload)
                usage = payload.get("usage")
                if not isinstance(usage, dict):
                    usage = {}
                priced = str(payload.get("model") or body["model"])
                inr = cost_inr(priced, _as_int(usage.get("prompt_tokens")), _as_int(usage.get("completion_tokens")))
                if expected is None:
                    accepted = await judge_yes(client, path, api_key, answer)
                    accuracy = Decimal("1") if accepted else Decimal("0")
                else:
                    accuracy = Decimal("1") if answer == expected else Decimal("0")
                scores.append(
                    {
                        "case_id": str(case["id"]),
                        "version": version,
                        "model": model,
                        "accuracy": accuracy,
                        "latency_ms": latency_ms,
                        "inr": inr,
                        "answer": answer[:16000],
                    }
                )
    finally:
        await client.aclose()
    return scores


def aggregate(scores: list[dict[str, object]]) -> list[dict[str, object]]:
    """Build one comparison row per version and model: mean accuracy, mean latency, total rupees.

    Used by: finish, before the rows are stored.
    Changing this: stores a per-case row as the comparison, or averages rupees instead of
    summing them. Accuracy is the fraction of exact matches.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    groups: dict[tuple[int, str], list[dict[str, object]]] = {}
    for score in scores:
        key = (int(score["version"]), str(score["model"]))
        groups.setdefault(key, []).append(score)
    rows: list[dict[str, object]] = []
    for (version, model), items in groups.items():
        count = Decimal(len(items))
        accuracy = sum((Decimal(str(item["accuracy"])) for item in items), Decimal("0")) / count
        latency = sum((Decimal(int(item["latency_ms"])) for item in items), Decimal("0")) / count
        total = sum((Decimal(str(item["inr"])) for item in items), Decimal("0"))
        rows.append(
            {
                "version": version,
                "model": model,
                "accuracy": accuracy,
                "mean_latency_ms": latency,
                "total_inr": total,
            }
        )
    rows.sort(key=lambda item: (int(item["version"]), str(item["model"])))
    return rows


def save_done(run_id: str, scores: list[dict[str, object]], comparison: list[dict[str, object]]) -> None:
    """Store case results and comparison rows, then mark the run done.

    Used by: finish, after every gateway call succeeded.
    Changing this: marks a run done with no comparison, or leaves it running so the loop
    claims it again. The inserts and the status update commit together.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    with _connect() as conn:
        with conn.transaction():
            for score in scores:
                conn.execute(
                    """
                    INSERT INTO eval_results (
                        id, run_id, case_id, version, model, accuracy, latency_ms, inr, answer
                    )
                    VALUES (%s, %s::uuid, %s::uuid, %s, %s, %s, %s, %s, %s)
                    """,
                    (
                        uuid.uuid4(),
                        run_id,
                        score["case_id"],
                        score["version"],
                        score["model"],
                        score["accuracy"],
                        score["latency_ms"],
                        score["inr"],
                        score["answer"],
                    ),
                )
            for row in comparison:
                conn.execute(
                    """
                    INSERT INTO eval_comparisons (
                        id, run_id, version, model, accuracy, mean_latency_ms, total_inr
                    )
                    VALUES (%s, %s::uuid, %s, %s, %s, %s, %s)
                    """,
                    (
                        uuid.uuid4(),
                        run_id,
                        row["version"],
                        row["model"],
                        row["accuracy"],
                        row["mean_latency_ms"],
                        row["total_inr"],
                    ),
                )
            conn.execute(
                "UPDATE eval_runs SET status = 'done' WHERE id = %s::uuid",
                (run_id,),
            )
    log.info("eval run stored id=%s rows=%s", run_id, len(comparison))


def mark_failed(run_id: str) -> None:
    """Mark a running eval as failed. A row that is already finished is left as it is.

    Used by: finish, when a gateway call or the store step raises.
    Changing this: leaves the row running, so a later claim of pending rows skips it forever.
    The comparison rows are not written on this path.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    with _connect() as conn:
        conn.execute(
            """
            UPDATE eval_runs
            SET status = 'failed'
            WHERE id = %s::uuid AND status = 'running'
            """,
            (run_id,),
        )
        conn.commit()


def run_view(run_id: str) -> dict[str, object] | None:
    """Return the run status and comparison. Return None when the id is missing.

    Used by: execute_run, after the run is finished or when it was already finished.
    Changing this: drops a model from the returned comparison. The control GET route reads
    the same tables on its own.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    parsed = _parse_uuid(run_id)
    if parsed is None:
        return None
    with _connect() as conn:
        row = conn.execute(
            """
            SELECT id::text, status, prompt_name, version_a, version_b, model_a, model_b
            FROM eval_runs
            WHERE id = %s
            """,
            (parsed,),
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
            (parsed,),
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


async def write_quality_ranks(comparison: list[dict[str, object]]) -> None:
    """Store the best quality score for each provider that listed a compared model.

    Used by: finish, after the comparison is stored. The gateway does not write this hash.
    Changing this: leaves best_quality on the xAI seed after a run, or lets a lower accuracy
    win because latency was subtracted at the wrong scale. A Redis error is logged.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    best: dict[str, Decimal] = {}
    for row in comparison:
        provider = _provider_for(str(row["model"]))
        if provider is None:
            continue
        score = quality_score(Decimal(str(row["accuracy"])), Decimal(str(row["mean_latency_ms"])))
        current = best.get(provider.name)
        if current is None or score > current:
            best[provider.name] = score
    if not best:
        return
    client = _redis()
    try:
        await client.hset("quality:rank", mapping={name: format(score, "f") for name, score in best.items()})
    except Exception as exc:
        log.warning("quality rank write failed (%s)", exc.__class__.__name__)
    finally:
        await client.aclose()


def _is_judge_run(run_id: str) -> bool:
    with _connect() as conn:
        found = conn.execute(
            "SELECT judge_mock FROM eval_runs WHERE id = %s::uuid", (run_id,)
        ).fetchone()
    return bool(found and found[0])


async def finish(row: dict[str, object]) -> None:
    from shared.providers import judge_mode

    run_id = str(row["id"])
    try:
        mock = await asyncio.to_thread(_is_judge_run, run_id)
    except Exception:
        await asyncio.to_thread(mark_failed, run_id)
        raise
    token = judge_mode.set(mock)
    try:
        await _finish(row)
    finally:
        judge_mode.reset(token)


async def _finish(row: dict[str, object]) -> None:
    """Score one claimed run through the gateway and store the comparison.

    Used by: execute_run and run_forever.
    Changing this: calls a vendor with a vendor key, or skips the quality rank update.
    A failure marks the run failed and is raised again for the caller.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    run_id = str(row["id"])
    temporary_key = None
    try:
        from shared.providers import judge_mode

        temporary_key = await asyncio.to_thread(_demo_eval_key, run_id)
        if temporary_key:
            judge_mode.set(True)
        elif judge_mode.get() and not os.environ.get("TOMATO_JUDGE_TOKEN", ""):
            raise RuntimeError("verification mode is disabled")
        if temporary_key:
            api_key = temporary_key
        else:
            api_key, _team_id = await ensure_runner_key()
        cases = await asyncio.to_thread(load_cases, str(row["dataset_id"]))
        scores = await score_cases(row, cases, api_key)
        comparison = aggregate(scores)
        await asyncio.to_thread(save_done, run_id, scores, comparison)
        if not judge_mode.get():
            await write_quality_ranks(comparison)
    except Exception:
        try:
            await asyncio.to_thread(mark_failed, run_id)
        except Exception as exc:
            log.warning("eval run fail mark failed id=%s (%s)", run_id, exc.__class__.__name__)
        raise
    finally:
        if temporary_key:
            await asyncio.to_thread(_revoke_demo_eval_key, temporary_key)


def _demo_eval_key(run_id: str) -> str | None:
    from shared import demo
    from shared.keys import hash_key

    with _connect() as conn:
        row = conn.execute(
            "SELECT demo_team_id::text FROM eval_runs WHERE id=%s::uuid", (run_id,)
        ).fetchone()
        if row is None or row[0] is None:
            return None
        key = demo.new_key()
        conn.execute(
            "INSERT INTO api_keys (id,team_id,key_hash,rpm) VALUES (%s,%s,%s,30)",
            (uuid.uuid4(), row[0], hash_key(key)),
        )
        return key


def _revoke_demo_eval_key(key: str) -> None:
    from shared.keys import hash_key

    digest = hash_key(key)
    with _connect() as conn:
        conn.execute("UPDATE api_keys SET revoked_at=now() WHERE key_hash=%s", (digest,))
    from redis import Redis as SyncRedis

    client = SyncRedis.from_url(os.environ["REDIS_URL"], decode_responses=True, socket_connect_timeout=2)
    try:
        client.delete("apikey:" + digest)
    finally:
        client.close()


async def execute_run(run_id: str) -> dict[str, object]:
    """Claim one pending run, score it, and return the stored view. A finished run is returned as stored.

    Used by: tests and any caller that already knows the run id. The process loop uses run_forever.
    Changing this: scores a run that is already done, which spends the runner budget again.
    A missing id raises LookupError.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    claimed = await asyncio.to_thread(claim_run, run_id)
    if claimed is None:
        view = await asyncio.to_thread(run_view, run_id)
        if view is None:
            raise LookupError(run_id)
        return view
    await finish(claimed)
    view = await asyncio.to_thread(run_view, run_id)
    if view is None:
        raise LookupError(run_id)
    return view


async def run_forever() -> None:
    """Claim pending runs until SIGINT or SIGTERM. An idle loop waits one second.

    Used by: eval_runner.__main__.main after migrations. This is not a Compose service.
    Changing this: makes python -m eval_runner exit immediately, or scores runs outside
    the gateway. One failed run is logged and the loop continues.
    Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
    """
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()

    def _stop() -> None:
        """Ask the eval loop to finish after the current run.

        Used by: the SIGINT and SIGTERM handlers in run_forever.
        Changing this: leaves python -m eval_runner running after a stop signal.
        Test: `uv run pytest tests/test_prompts.py::test_eval_compares_versions_and_a_second_run_fits`.
        """
        log.info("eval runner stopping")
        stop.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, _stop)
    log.info("eval runner polling for pending runs")
    while not stop.is_set():
        try:
            claimed = await asyncio.to_thread(claim_run, None)
        except Exception as exc:
            log.warning("eval claim failed (%s)", exc.__class__.__name__)
            claimed = None
        if claimed is None:
            try:
                await asyncio.wait_for(stop.wait(), timeout=1.0)
            except TimeoutError:
                continue
            continue
        try:
            await finish(claimed)
            log.info("eval run done id=%s", claimed["id"])
        except Exception as exc:
            log.warning("eval run failed id=%s (%s)", claimed["id"], exc.__class__.__name__)
