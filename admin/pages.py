"""HTML for the admin pages. The control routes own the writes."""

from __future__ import annotations

import html
from typing import Any

from shared.judge_view import sanitize, viewer_active


def _esc(value: object) -> str:
    """Escape one value for HTML text and attributes.

    Used by: every page builder in this module.
    Changing this: lets a team name or topic break out of the page.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    return html.escape(str(value if value is not None else ""), quote=True)


def _page(title: str, body: str) -> str:
    """Wrap one admin body in a small document.

    Used by: the page builders. Control returns this string as HTML.
    Changing this: drops the title or the link back to the team list.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    return (
        "<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\">"
        f"<title>{_esc(title)}</title><style>"
        "body{font-family:sans-serif;margin:2rem;max-width:52rem}"
        "table{border-collapse:collapse}td,th{border:1px solid #ccc;padding:.4rem .6rem}"
        "label{display:block;margin-top:.6rem}form{margin:1rem 0}"
        "</style></head><body>"
        f"{_navigation()}"
        f"<h1>{_esc(title)}</h1>{body}</body></html>"
    )


def _navigation() -> str:
    if viewer_active():
        return (
            '<p><a href="/admin">Teams</a> · <a href="/admin/prompts">Prompts and evaluations</a>'
            ' · <a href="/dashboard">Dashboard</a></p>'
            "<p><strong>Read-only judge view.</strong> Secrets and personal data are hidden. "
            "Changes are disabled.</p>"
        )
    return '<p><a href="/admin">Teams</a></p>'


def _options(current: str) -> str:
    """Return policy <option> tags with the current policy selected.

    Used by: new_team_page and team_page.
    Changing this: offers a policy the teams table rejects, or drops the selected mark.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    parts: list[str] = []
    for policy in ("cheapest", "fastest", "best_quality"):
        selected = " selected" if policy == current else ""
        parts.append(f"<option value=\"{_esc(policy)}\"{selected}>{_esc(policy)}</option>")
    return "".join(parts)


def team_list_page(
    teams: list[dict[str, Any]], prompts: list[dict[str, Any]] | None = None
) -> str:
    """Render the team table and the promote form.

    Used by: GET /admin.
    Changing this: hides a team, or posts promote somewhere other than the prompt handler.
    The plaintext key is not on this page.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    if viewer_active():
        teams = sanitize(teams)
    rows = []
    for team in teams:
        topics = ", ".join(str(topic) for topic in team.get("blocked_topics") or [])
        rows.append(
            "<tr>"
            f"<td><a href=\"/admin/teams/{_esc(team['id'])}\">{_esc(team['name'])}</a></td>"
            f"<td>{_esc(team['policy'])}</td>"
            f"<td>{_esc(team['rpm'])}</td>"
            f"<td>{_esc(team['budget_inr'])}</td>"
            f"<td>{_esc(team['budget_tokens'])}</td>"
            f"<td>{_esc(topics)}</td>"
            f"<td>{_esc(team.get('shadow_model') or '')}</td>"
            "</tr>"
        )
    body = (
        "<p><a href=\"/admin/teams/new\">New team</a></p>"
        "<table><thead><tr><th>Name</th><th>Policy</th><th>RPM</th>"
        "<th>Budget INR</th><th>Tokens</th><th>Blocked topics</th><th>Shadow model</th>"
        "</tr></thead><tbody>"
        + "".join(rows)
        + "</tbody></table>"
        "<h2>Promote a prompt</h2>"
        "<form method=\"post\" action=\"/admin/prompts/promote\">"
        "<label>Name <input name=\"name\" required></label>"
        "<label>Version <input name=\"version\" type=\"number\" min=\"1\" required></label>"
        "<button type=\"submit\">Promote</button></form>"
    )
    if viewer_active():
        body = body.replace('<p><a href="/admin/teams/new">New team</a></p>', "", 1)
        body = body.split("<h2>Promote a prompt</h2>", 1)[0]
        body += "<h2>Prompts</h2>" + _prompt_table(prompts or [])
        body += '<p><a href="/admin/prompts">View all prompts and evaluation runs</a></p>'
    return _page("Teams", body)


def new_team_page(message: str = "") -> str:
    """Render the create-team form.

    Used by: GET /admin/teams/new and a rejected POST.
    Changing this: posts the form to a handler that does not create the team.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    note = f"<p>{_esc(message)}</p>" if message else ""
    body = (
        note
        + "<form method=\"post\" action=\"/admin/teams\">"
        "<label>Name <input name=\"name\" required></label>"
        "<label>RPM <input name=\"rpm\" type=\"number\" min=\"0\" value=\"60\" required></label>"
        "<label>Budget INR <input name=\"budget_inr\" value=\"1000\" required></label>"
        "<label>Budget tokens <input name=\"budget_tokens\" type=\"number\" min=\"0\" value=\"1000000\" required></label>"
        f"<label>Policy <select name=\"policy\">{_options('best_quality')}</select></label>"
        "<label>Blocked topics <textarea name=\"blocked_topics\"></textarea></label>"
        "<button type=\"submit\">Create team</button></form>"
    )
    return _page("New team", body)


def key_page(team_id: str, api_key: str, message: str) -> str:
    """Render a plaintext key once.

    Used by: the create-team and create-key handlers when the caller sent a form.
    Changing this: hides the key, or shows it again on a later page. The key is not logged.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    body = (
        f"<p>{_esc(message)}</p>"
        f"<p><code>{_esc(api_key)}</code></p>"
        f"<p><a href=\"/admin/teams/{_esc(team_id)}\">Back to the team</a></p>"
    )
    return _page("API key", body)


def team_page(
    team: dict[str, Any],
    message: str = "",
    comparisons: list[tuple[Any, ...]] | None = None,
) -> str:
    """Render the forms for budget, policy, topics, and a new key.

    Used by: GET /admin/teams/{id}.
    Changing this: drops a write the admin UI is required to offer. Posts stay on this
    team's handlers. The page does not show an existing key.
    Test: `uv run pytest tests/test_admin.py::test_admin_pages_create_update_and_promote`.
    """
    if viewer_active():
        team = sanitize(team)
        comparisons = sanitize(comparisons) if comparisons is not None else None
    team_id = _esc(team["id"])
    topics = "\n".join(str(topic) for topic in team.get("blocked_topics") or [])
    note = f"<p>{_esc(message)}</p>" if message else ""
    if viewer_active():
        fields = (
            ("Team id", team["id"]),
            ("Name", team["name"]),
            ("RPM", team["rpm"]),
            ("Budget INR", team["budget_inr"]),
            ("Budget tokens", team["budget_tokens"]),
            ("Budget refill", "on" if team.get("budget_refill") else "off"),
            ("Routing policy", team["policy"]),
            ("Shadow model", team.get("shadow_model") or ""),
            ("Blocked topics", topics),
        )
        body = "<table><tbody>" + "".join(
            f"<tr><th>{_esc(label)}</th><td>{_esc(value)}</td></tr>"
            for label, value in fields
        ) + "</tbody></table>"
    else:
        body = _team_forms(team, team_id, topics, note)
    if comparisons is not None:
        rows = "".join(
            "<tr>" + "".join(f"<td>{_esc(value)}</td>" for value in row) + "</tr>"
            for row in comparisons
        )
        body += (
            "<h2>Shadow comparisons</h2>"
            "<table><thead><tr><th>Request</th><th>Primary model</th>"
            "<th>Primary latency ms</th><th>Primary INR</th><th>Shadow provider</th>"
            "<th>Shadow model</th><th>Shadow output length</th>"
            "<th>Shadow latency ms</th><th>Shadow INR</th></tr></thead><tbody>"
            + rows
            + "</tbody></table>"
        )
    return _page(str(team["name"]), body)


def _team_forms(team: dict[str, Any], team_id: str, topics: str, note: str) -> str:
    body = (
        note
        + f"<p>Refill is {'on' if team.get('budget_refill') else 'off'}.</p>"
        + f"<form method=\"post\" action=\"/admin/teams/{team_id}/budget\">"
        f"<label>RPM <input name=\"rpm\" type=\"number\" min=\"0\" value=\"{_esc(team['rpm'])}\" required></label>"
        f"<label>Budget INR <input name=\"budget_inr\" value=\"{_esc(team['budget_inr'])}\" required></label>"
        f"<label>Budget tokens <input name=\"budget_tokens\" type=\"number\" min=\"0\" value=\"{_esc(team['budget_tokens'])}\" required></label>"
        "<button type=\"submit\">Save budget</button></form>"
        f"<form method=\"post\" action=\"/admin/teams/{team_id}/policy\">"
        f"<label>Policy <select name=\"policy\">{_options(str(team['policy']))}</select></label>"
        f"<label>Shadow model <input name=\"shadow_model\" value=\"{_esc(team.get('shadow_model') or '')}\"></label>"
        "<button type=\"submit\">Save policy</button></form>"
        f"<form method=\"post\" action=\"/admin/teams/{team_id}/topics\">"
        f"<label>Blocked topics <textarea name=\"blocked_topics\">{_esc(topics)}</textarea></label>"
        "<button type=\"submit\">Save topics</button></form>"
        f"<form method=\"post\" action=\"/admin/teams/{team_id}/keys\">"
        "<button type=\"submit\">Create key</button></form>"
    )
    return body


def _prompt_table(prompts: list[dict[str, Any]]) -> str:
    if viewer_active():
        prompts = sanitize(prompts)
    rows = "".join(
        "<tr>"
        f"<td>{_esc(item['name'])}</td>"
        f"<td>{_esc(item['version'])}</td>"
        f"<td>{_esc(item['status'])}</td>"
        f"<td><pre style=\"white-space:pre-wrap\">{_esc(item['template'])}</pre></td>"
        "</tr>"
        for item in prompts
    )
    return (
        "<table><thead><tr><th>Name</th><th>Version</th><th>Status</th><th>Template</th>"
        "</tr></thead><tbody>" + rows + "</tbody></table>"
    )


def prompts_page(prompts: list[dict[str, Any]], runs: list[dict[str, Any]]) -> str:
    if viewer_active():
        runs = sanitize(runs)
    rows = "".join(
        "<tr>"
        f'<td><a href="/api/eval/runs/{_esc(run["id"])}">{_esc(run["id"])}</a></td>'
        + "".join(
            f"<td>{_esc(run[key])}</td>"
            for key in ("prompt_name", "version_a", "version_b", "model_a", "model_b", "status")
        )
        + "</tr>"
        for run in runs
    )
    body = (
        "<p>Showing up to 200 of the most recent prompt records and 50 recent evaluation runs.</p>"
        + _prompt_table(prompts)
        + "<h2>Evaluation runs</h2><table><thead><tr><th>Run</th><th>Prompt</th>"
        "<th>Version A</th><th>Version B</th><th>Model A</th><th>Model B</th><th>Status</th>"
        "</tr></thead><tbody>" + rows + "</tbody></table>"
    )
    return _page("Prompts and evaluations", body)
