"""Dashboard queries. The page reads Postgres and never tails the trace stream."""

from __future__ import annotations

import asyncio
import html
import json
import os
from decimal import Decimal
from typing import Any

import psycopg
from fastapi import APIRouter
from fastapi.responses import HTMLResponse

from shared.judge_view import sanitize, viewer_active

router = APIRouter()


def _float(value: object) -> float | None:
    """Return a float, or None when the query produced no percentile.

    Used by: _load for p50 and p95.
    Changing this: shows a blank latency as zero. One successful row returns that latency
    for both percentiles.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    if value is None:
        return None
    return float(value)


def _rate(part: int, whole: int) -> float:
    """Return part / whole, or 0 when whole is 0.

    Used by: _load for the error rate and the cache hit rate.
    Changing this: divides by zero on an empty window, or reports a hit rate that ignores
    traces.cache_hit. The rate is hits divided by every row in the window.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    if whole <= 0:
        return 0.0
    return part / whole


def _inr(value: object) -> str:
    """Format a numeric rupee amount without scientific notation.

    Used by: _load for spend and for each recent row.
    Changing this: changes the spend text on the page. The value is already rupees, not
    milli-rupees.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    return format(Decimal(str(value if value is not None else 0)), "f")


def _messages(value: object) -> object:
    """Return stored messages as a Python value. A JSON string is decoded.

    Used by: _load for each recent row. The HTML table does not print message bodies.
    Changing this: hides the redacted request text from the dashboard JSON. The judge reads
    that text from the public origin.
    Test: `uv run pytest tests/test_judge.py::test_pii_is_absent_from_the_recorded_body tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _load(hours: int) -> dict[str, object]:
    """Query latency, error rate, spend, cache hit rate, and recent rows for the window.

    Used by: dashboard, through a worker thread. Each recent row includes the stored messages.
    Changing this: mixes teams, counts errors as success, or reads Redis instead of Postgres.
    p50 and p95 use successful rows only. Hit rate is hits divided by every row in the window.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert tests/test_judge.py::test_pii_is_absent_from_the_recorded_body`.
    """
    window = min(168, max(1, hours))
    with psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5) as conn:
        percentile = conn.execute(
            """
            SELECT
                percentile_cont(0.50) WITHIN GROUP (ORDER BY latency_ms) AS p50,
                percentile_cont(0.95) WITHIN GROUP (ORDER BY latency_ms) AS p95
            FROM traces
            WHERE status = 'success' AND created_at >= now() - (%s * interval '1 hour')
            """,
            (window,),
        ).fetchone()
        totals = conn.execute(
            """
            SELECT
                count(*) AS total,
                count(*) FILTER (WHERE status <> 'success') AS errors,
                count(*) FILTER (WHERE cache_hit) AS hits
            FROM traces
            WHERE created_at >= now() - (%s * interval '1 hour')
            """,
            (window,),
        ).fetchone()
        spend = conn.execute(
            """
            SELECT
                t.team_id::text,
                teams.name,
                coalesce(sum(t.inr), 0) AS inr,
                count(*) AS requests,
                count(*) FILTER (WHERE t.cache_hit) AS hits
            FROM traces AS t
            JOIN teams ON teams.id = t.team_id
            WHERE t.created_at >= now() - (%s * interval '1 hour')
            GROUP BY t.team_id, teams.name
            ORDER BY sum(t.inr) DESC, teams.name
            """,
            (window,),
        ).fetchall()
        recent = conn.execute(
            """
            SELECT
                t.request_id::text, t.team_id::text, teams.name, t.provider,
                t.requested_model, t.outbound_model, t.prompt_tokens, t.completion_tokens,
                t.inr, t.usage_source, t.latency_ms, t.ttft_ms, t.cache_hit, t.status,
                t.error_type, t.messages
            FROM traces AS t
            JOIN teams ON teams.id = t.team_id
            WHERE t.created_at >= now() - (%s * interval '1 hour')
            ORDER BY t.created_at DESC
            LIMIT 50
            """,
            (window,),
        ).fetchall()
    total = int(totals[0]) if totals else 0
    errors = int(totals[1]) if totals else 0
    hits = int(totals[2]) if totals else 0
    return {
        "hours": window,
        "latency_p50_ms": _float(percentile[0]) if percentile else None,
        "latency_p95_ms": _float(percentile[1]) if percentile else None,
        "error_rate": _rate(errors, total),
        "cache_hit_rate": _rate(hits, total),
        "spend_by_team": [
            {
                "team_id": row[0],
                "team_name": row[1],
                "inr": _inr(row[2]),
                "requests": int(row[3]),
                "cache_hit_rate": _rate(int(row[4]), int(row[3])),
            }
            for row in spend
        ],
        "recent": [
            {
                "request_id": row[0],
                "team_id": row[1],
                "team_name": row[2],
                "provider": row[3],
                "requested_model": row[4],
                "outbound_model": row[5],
                "prompt_tokens": int(row[6]),
                "completion_tokens": int(row[7]),
                "inr": _inr(row[8]),
                "usage_source": row[9],
                "latency_ms": int(row[10]),
                "ttft_ms": None if row[11] is None else int(row[11]),
                "cache_hit": bool(row[12]),
                "status": row[13],
                "error_type": row[14],
                "messages": _messages(row[15]),
            }
            for row in recent
        ],
    }


def _cell(value: object) -> str:
    """Escape one table cell.

    Used by: _page for every value printed into HTML.
    Changing this: lets a team name or model id break the page markup.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    return html.escape("" if value is None else str(value))


def _page(data: dict[str, Any]) -> str:
    """Render the dashboard as one HTML page with a table and a JSON block.

    Used by: the GET /dashboard route.
    Changing this: hides latency, error rate, spend, or the recent call. The JSON block includes
    recent messages. The HTML table does not print those bodies.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert`.
    """
    if viewer_active():
        data = {
            **data,
            "recent": [
                {**row, "messages": "[Hidden in read-only judge view]"}
                for row in data["recent"]
            ],
        }
        data = sanitize(data)
    p50 = data["latency_p50_ms"]
    p95 = data["latency_p95_ms"]
    spend_rows = "".join(
        "<tr><td>{name}</td><td>{team}</td><td>{inr}</td><td>{requests}</td><td>{hit}</td></tr>".format(
            name=_cell(row["team_name"]),
            team=_cell(row["team_id"]),
            inr=_cell(row["inr"]),
            requests=_cell(row["requests"]),
            hit=_cell(row["cache_hit_rate"]),
        )
        for row in data["spend_by_team"]
    )
    recent_rows = "".join(
        "<tr><td>{name}</td><td>{provider}</td><td>{model}</td><td>{prompt}</td>"
        "<td>{completion}</td><td>{inr}</td><td>{latency}</td><td>{status}</td><td>{cache}</td></tr>".format(
            name=_cell(row["team_name"]),
            provider=_cell(row["provider"]),
            model=_cell(row["outbound_model"]),
            prompt=_cell(row["prompt_tokens"]),
            completion=_cell(row["completion_tokens"]),
            inr=_cell(row["inr"]),
            latency=_cell(row["latency_ms"]),
            status=_cell(row["status"]),
            cache=_cell(row["cache_hit"]),
        )
        for row in data["recent"]
    )
    blob = json.dumps(data).replace("<", "\\u003c")
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<title>Tomato dashboard</title>
<style>
body {{ font-family: sans-serif; margin: 2rem; }}
table {{ border-collapse: collapse; margin: 1rem 0 2rem; }}
th, td {{ border: 1px solid #ccc; padding: 0.4rem 0.6rem; text-align: left; }}
</style>
</head>
<body>
<h1>Tomato dashboard</h1>
{_viewer_banner()}
<p>Window: last {_cell(data["hours"])} hours</p>
<table>
<tr><th>Latency p50 (ms)</th><td id="p50">{_cell(p50)}</td></tr>
<tr><th>Latency p95 (ms)</th><td id="p95">{_cell(p95)}</td></tr>
<tr><th>Error rate</th><td id="error-rate">{_cell(data["error_rate"])}</td></tr>
<tr><th>Cache hit rate</th><td id="cache-hit-rate">{_cell(data["cache_hit_rate"])}</td></tr>
</table>
<h2>Spend by team</h2>
<table>
<tr><th>Team</th><th>Team id</th><th>INR</th><th>Requests</th><th>Cache hit rate</th></tr>
{spend_rows}
</table>
<h2>Recent requests</h2>
<table>
<tr><th>Team</th><th>Provider</th><th>Model</th><th>Prompt tokens</th><th>Completion tokens</th><th>INR</th><th>Latency ms</th><th>Status</th><th>Cache hit</th></tr>
{recent_rows}
</table>
<script type="application/json" id="dashboard-data">{blob}</script>
</body>
</html>
"""


def _viewer_banner() -> str:
    if not viewer_active():
        return ""
    return (
        '<p><a href="/admin">Teams</a> · <a href="/admin/prompts">Prompts and evaluations</a></p>'
        "<p><strong>Read-only judge view.</strong> Conversation content, secrets, and personal "
        "data are hidden.</p>"
    )


@router.get("/dashboard", response_class=HTMLResponse)
async def dashboard(hours: int = 24) -> HTMLResponse:
    """GET /dashboard. Show p50, p95, error rate, spend by team, and cache hit rate.

    Used by: the control app. Caddy sends /dashboard to this process. The page does not read
    the Redis stream.
    Changing this: puts the trace insert on the hot path, or hides the call from its team.
    Cache hit rate is hits divided by every row in the window, from traces.cache_hit.
    Test: `uv run pytest tests/test_traces.py::test_stream_lands_on_the_dashboard_without_a_hot_path_insert tests/test_cache.py::test_same_team_hits_and_the_dashboard_shows_the_rate`.
    """
    data = await asyncio.to_thread(_load, hours)
    return HTMLResponse(_page(data))
