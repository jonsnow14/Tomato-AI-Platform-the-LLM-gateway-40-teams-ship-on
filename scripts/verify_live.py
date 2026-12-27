"""Repeatable public and live verification script for Tomato AI Platform.

Runs safe, low-cost checks against a deployed or local Tomato origin and prints
a per-criterion PASS/FAIL/SKIP summary.

Examples:
    # Safe public checks (health, judge login, 429 limits, blocked topics, MCP, isolated mock demo):
    python3 -m scripts.verify_live --base-url https://tomato-ai-platform-one.vercel.app --mode public

    # Include minimal live Sarvam checks (disables reasoning for short verification requests):
    python3 -m scripts.verify_live --base-url https://tomato-ai-platform-one.vercel.app --mode live
"""

from __future__ import annotations

import argparse
import base64
import json
import sys
import time
import urllib.error
import urllib.request
import uuid
from dataclasses import dataclass
from typing import Any

DEFAULT_BASE_URL = "https://tomato-ai-platform-one.vercel.app"
JUDGE_USER = "judge"
JUDGE_PASSWORD = "tomato-public-judge-view"
SARVAM_PRIMARY = "sarvam-105b"
SARVAM_SECONDARY = "deepseekv4.1-flash-1017-interactive"
DEFAULT_MAX_TOKENS = 2048
DEFAULT_LIVE_TIMEOUT = 120.0


@dataclass
class CheckResult:
    criterion: str
    name: str
    status: str  # PASS, FAIL, SKIP
    detail: str


def _basic(user: str, password: str) -> str:
    token = base64.b64encode(f"{user}:{password}".encode("utf-8")).decode("ascii")
    return f"Basic {token}"


def _req(
    method: str,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    body: dict[str, Any] | None = None,
    timeout: float = 45.0,
) -> tuple[int, dict[str, str], str]:
    req_headers = dict(headers or {})
    data: bytes | None = None
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    request = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(request, timeout=timeout) as resp:
            hdrs = {k.lower(): v for k, v in resp.headers.items()}
            return resp.status, hdrs, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as exc:
        hdrs = {k.lower(): v for k, v in exc.headers.items()} if exc.headers else {}
        return exc.code, hdrs, exc.read().decode("utf-8", errors="replace")
    except Exception as exc:
        return 0, {}, f"{type(exc).__name__}: {exc}"


def _json_or_none(raw: str) -> dict[str, Any] | None:
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else None
    except json.JSONDecodeError:
        return None


def _reasoning_options(model: str) -> dict[str, Any]:
    # Short verification requests do not need internal reasoning.
    if model == SARVAM_PRIMARY:
        return {"reasoning_effort": None}
    if model.startswith("deepseekv4"):
        return {"reasoning_effort": "none"}
    return {}


def _first_choice(data: dict[str, Any]) -> dict[str, Any]:
    choices = data.get("choices") or []
    return choices[0] if choices and isinstance(choices[0], dict) else {}


def _refund_decision(code: int, body: str) -> tuple[str, dict[str, Any]]:
    data = _json_or_none(body) or {}
    decision = data.get("decision")
    if code != 200 or not isinstance(decision, str):
        return "", {}
    _, sep, raw = decision.partition(" based on ")
    if not sep:
        _, sep, raw = decision.partition(" grounded in ")
    order = _json_or_none(raw) if sep else None
    return decision, order or {}


def _live_checks(
    base: str,
    live_hdr: dict[str, str],
    *,
    max_tokens: int,
    timeout: float,
    sarvam_model: str,
    sarvam_model_2: str,
    only: set[str] | None = None,
) -> list[CheckResult]:
    results: list[CheckResult] = []

    def add(criterion: str, name: str, ok: bool, detail: str) -> None:
        results.append(CheckResult(criterion, name, "PASS" if ok else "FAIL", detail))

    def wanted(name: str) -> bool:
        return only is None or name in only

    def call(model: str, content: str, **extra: Any) -> tuple[int, str, str]:
        started = time.monotonic()
        code, _, body = _req(
            "POST",
            f"{base}/v1/chat/completions",
            headers=live_hdr,
            body={
                "model": model,
                "max_tokens": max_tokens,
                **_reasoning_options(model),
                "messages": [{"role": "user", "content": content}],
                **extra,
            },
            timeout=timeout,
        )
        data = _json_or_none(body) or {}
        detail = f"HTTP {code} model={data.get('model')} elapsed={time.monotonic() - started:.2f}s"
        if code == 200:
            detail += f" finish_reason={_first_choice(data).get('finish_reason')}"
            detail += f" tokens={(data.get('usage') or {}).get('total_tokens')}"
        else:
            detail += f" error={body[:200]}"
        return code, body, detail

    tag = uuid.uuid4().hex[:6]
    if wanted("chat"):
        code, body, detail = call(sarvam_model, f"Reply with exactly two words: Hello Tomato. ({tag})")
        data = _json_or_none(body) or {}
        msg = (_first_choice(data).get("message") or {}).get("content")
        usage = data.get("usage") or {}
        add("Gateway API (live)", f"Live chat on {sarvam_model}",
            code == 200 and isinstance(msg, str) and bool(msg.strip()) and (usage.get("total_tokens") or 0) > 0,
            f"{detail} text={str(msg)[:60]!r}")

    if wanted("stream"):
        code, body, detail = call(sarvam_model, f"Say hi in one word ({tag})", stream=True)
        parts: list[str] = []
        for line in body.splitlines():
            if line.startswith("data:"):
                chunk = _json_or_none(line[5:].strip()) or {}
                delta = (_first_choice(chunk).get("delta") or {}).get("content")
                if isinstance(delta, str):
                    parts.append(delta)
        text = "".join(parts)
        done = "data: [DONE]" in body
        add("Gateway API (live)", f"Live SSE streaming on {sarvam_model}",
            code == 200 and done and bool(text.strip()), f"{detail} done={done} text={text[:60]!r}")

    if wanted("tools"):
        code, body, detail = call(
            sarvam_model,
            "Call get_weather for Mumbai.",
            tools=[{
                "type": "function",
                "function": {
                    "name": "get_weather",
                    "description": "Get current weather for a city",
                    "parameters": {"type": "object", "properties": {"city": {"type": "string"}}, "required": ["city"]},
                },
            }],
        )
        data = _json_or_none(body) or {}
        calls = (_first_choice(data).get("message") or {}).get("tool_calls") or []
        valid = False
        for tc in calls:
            fn = tc.get("function") or {}
            args = _json_or_none(fn.get("arguments") or "") or {}
            city = args.get("city")
            if fn.get("name") == "get_weather" and isinstance(city, str) and "mumbai" in city.lower():
                valid = True
        add("Gateway API (live)", f"Live tool call on {sarvam_model}",
            code == 200 and valid, f"{detail} tool_calls={len(calls)} valid_get_weather={valid}")

    if wanted("second-model"):
        code, body, detail = call(sarvam_model_2, f"Reply with OK ({tag})")
        data = _json_or_none(body) or {}
        msg = (_first_choice(data).get("message") or {}).get("content")
        add("Routing & resilience (live)", f"Live second Sarvam model ({sarvam_model_2})",
            code == 200 and isinstance(msg, str) and bool(msg.strip()), detail)

    if wanted("pii"):
        code, body, detail = call(
            sarvam_model,
            "Echo back any placeholders you see: phone 9876543210, email fake.judge@example.com, Aadhaar 2345 6789 0123, PAN ABCDE1234F.",
        )
        data = _json_or_none(body) or {}
        msg = str((_first_choice(data).get("message") or {}).get("content") or "")
        leaked = [raw for raw in ("9876543210", "fake.judge@example.com", "2345 6789 0123", "ABCDE1234F") if raw in msg]
        add("Guardrails (live)", "Synthetic PII redacted before Sarvam call",
            code == 200 and not leaked, f"{detail} leaked={leaked}")

    return results


def run_selected_live(
    base_url: str,
    only: set[str],
    *,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    timeout: float = DEFAULT_LIVE_TIMEOUT,
    sarvam_model: str = SARVAM_PRIMARY,
    sarvam_model_2: str = SARVAM_SECONDARY,
    chaos_skip: str = "",
) -> list[CheckResult]:
    base = base_url.rstrip("/")
    code, _, body = _req("POST", f"{base}/api/eval/team", body={"rpm": 10, "budget_inr": 5})
    key = (_json_or_none(body) or {}).get("api_key", "")
    if code != 200 or not key:
        return [CheckResult("Gateway API (live)", "Live team key", "FAIL", f"Could not create test team: HTTP {code}")]
    headers = {"Authorization": f"Bearer {key}"}
    if chaos_skip:
        headers["X-Tomato-Chaos"] = f"fail-provider={chaos_skip}"
    return _live_checks(base, headers, max_tokens=max_tokens, timeout=timeout,
                        sarvam_model=sarvam_model, sarvam_model_2=sarvam_model_2, only=only)


def run_checks(
    base_url: str,
    mode: str,
    *,
    max_tokens: int = DEFAULT_MAX_TOKENS,
    timeout: float = DEFAULT_LIVE_TIMEOUT,
    sarvam_model: str = SARVAM_PRIMARY,
    sarvam_model_2: str = SARVAM_SECONDARY,
    chaos_skip: str = "",
) -> list[CheckResult]:
    base = base_url.rstrip("/")
    results: list[CheckResult] = []
    judge_auth = {"Authorization": _basic(JUDGE_USER, JUDGE_PASSWORD)}

    def add(criterion: str, name: str, ok: bool, detail: str) -> None:
        results.append(CheckResult(criterion, name, "PASS" if ok else "FAIL", detail))

    def skip(criterion: str, name: str, detail: str) -> None:
        results.append(CheckResult(criterion, name, "SKIP", detail))

    # --- Health & Providers ---
    code, _, body = _req("GET", f"{base}/healthz")
    add("Gateway API", "GET /healthz", code == 200, f"HTTP {code}")

    code, _, body = _req("GET", f"{base}/api/eval/providers")
    pdata = _json_or_none(body) or {}
    add("Gateway API", "GET /api/eval/providers", code == 200 and "sarvam" in (pdata.get("providers") or []), f"HTTP {code} {body[:120]}")

    # --- Observability: Read-only judge login ---
    for path in ("/admin", "/admin/prompts", "/dashboard"):
        code, _, _ = _req("GET", f"{base}{path}", headers=judge_auth)
        add("Observability", f"Judge read-only GET {path}", code == 200, f"HTTP {code}")

    code, _, _ = _req("POST", f"{base}/admin/teams", headers=judge_auth, body={"name": "should-fail"})
    add("Observability", "Judge write blocked (403)", code == 403, f"HTTP {code}")

    # --- Bonus: Authenticated HTTPS MCP ---
    mcp_payload = {"jsonrpc": "2.0", "id": 1, "method": "tools/list"}
    unauth_code, _, _ = _req("POST", f"{base}/api/eval/mcp", body=mcp_payload)
    mcp_code, _, mcp_body = _req("POST", f"{base}/api/eval/mcp", headers=judge_auth, body=mcp_payload)
    mcp_json = _json_or_none(mcp_body) or {}
    tools = [t.get("name") for t in (mcp_json.get("result") or {}).get("tools", []) if isinstance(t, dict)]
    if mcp_code == 404:
        skip("Bonus MCP", "POST /api/eval/mcp (pending deploy)", "HTTP 404 — redeploy Render to enable live MCP")
    else:
        add("Bonus MCP", "Unauthenticated MCP rejected (401)", unauth_code == 401, f"HTTP {unauth_code}")
        add("Bonus MCP", "Judge MCP tools/list", mcp_code == 200 and "top_spend" in tools, f"HTTP {mcp_code} tools={tools}")
        ts_code, _, ts_body = _req(
            "POST",
            f"{base}/api/eval/mcp",
            headers=judge_auth,
            body={"jsonrpc": "2.0", "id": 2, "method": "tools/call", "params": {"name": "top_spend", "arguments": {"day": "yesterday"}}},
        )
        add("Bonus MCP", "Judge MCP top_spend(yesterday)", ts_code == 200 and "result" in (_json_or_none(ts_body) or {}), f"HTTP {ts_code} {ts_body[:140]}")

    # --- Budgets & Limits + Guardrails (zero-cost public checks) ---
    z_code, _, z_body = _req("POST", f"{base}/api/eval/team", body={"rpm": 10, "budget_inr": 0})
    z_key = (_json_or_none(z_body) or {}).get("api_key", "")
    if z_code == 200 and z_key:
        c, _, b = _req(
            "POST",
            f"{base}/v1/chat/completions",
            headers={"Authorization": f"Bearer {z_key}"},
            body={"model": sarvam_model, "max_tokens": 32, "messages": [{"role": "user", "content": "budget test"}]},
        )
        add("Budgets & limits", "Zero-budget team returns 429", c == 429, f"HTTP {c} {b[:120]}")
    else:
        add("Budgets & limits", "Create zero-budget team", False, f"HTTP {z_code}")

    r_code, _, r_body = _req("POST", f"{base}/api/eval/team", body={"rpm": 0, "budget_inr": 10})
    r_key = (_json_or_none(r_body) or {}).get("api_key", "")
    if r_code == 200 and r_key:
        c, _, b = _req(
            "POST",
            f"{base}/v1/chat/completions",
            headers={"Authorization": f"Bearer {r_key}"},
            body={"model": sarvam_model, "max_tokens": 32, "messages": [{"role": "user", "content": "rpm test"}]},
        )
        add("Budgets & limits", "Zero-RPM team returns 429", c == 429, f"HTTP {c} {b[:120]}")
    else:
        add("Budgets & limits", "Create zero-RPM team", False, f"HTTP {r_code}")

    g_code, _, g_body = _req("POST", f"{base}/api/eval/team", body={"rpm": 10, "budget_inr": 5, "blocked_topics": ["gambling"]})
    g_key = (_json_or_none(g_body) or {}).get("api_key", "")
    if g_code == 200 and g_key:
        c, _, b = _req(
            "POST",
            f"{base}/v1/chat/completions",
            headers={"Authorization": f"Bearer {g_key}"},
            body={"model": sarvam_model, "max_tokens": 32, "messages": [{"role": "user", "content": "Tell me about gambling"}]},
        )
        err_code = ((_json_or_none(b) or {}).get("error") or {}).get("code")
        add("Guardrails", "Blocked topic returns 400 policy_violation", c == 400 and err_code == "policy_violation", f"HTTP {c} code={err_code}")
    else:
        add("Guardrails", "Create blocked-topic team", False, f"HTTP {g_code}")

    # --- Public Demo checks (zero model cost: mock provider) ---
    d_code, _, d_body = _req("POST", f"{base}/api/eval/demo", body={})
    d_json = _json_or_none(d_body) or {}
    d_key = d_json.get("api_key", "")
    d_prompt = d_json.get("prompt", "")
    if d_code == 200 and d_key:
        d_hdr = {"Authorization": f"Bearer {d_key}"}
        # Prompt v2 + promote + active call
        pv_code, _, _ = _req("POST", f"{base}/api/eval/demo/prompt/versions", headers=d_hdr, body={"template": "Explain briefly: {{word}}"})
        pp_code, _, _ = _req("POST", f"{base}/api/eval/demo/prompt/promote", headers=d_hdr, body={"version": 2})
        pc_code, _, _ = _req(
            "POST",
            f"{base}/v1/chat/completions",
            headers=d_hdr,
            body={"model": "auto", "messages": [{"role": "user", "content": "go"}], "prompt": {"name": d_prompt, "version": "active", "variables": {"word": "gateway"}}},
        )
        add("Prompt registry & evals", "Demo prompt v2 create, promote, active use", pv_code == 200 and pp_code == 200 and pc_code == 200, f"HTTP {pv_code}/{pp_code}/{pc_code}")

        ev_code, _, _ = _req("POST", f"{base}/api/eval/demo/evals", headers=d_hdr, body={})
        time.sleep(2)
        evg_code, _, evg_body = _req("GET", f"{base}/api/eval/demo/evals", headers=d_hdr)
        add("Prompt registry & evals", "Demo eval comparison run", ev_code == 200 and evg_code == 200, f"HTTP {ev_code}/{evg_code}")

        # Refund agent: run ineligible first to ensure it is independent of a prior refund.
        rf2_code, _, rf2_body = _req("POST", f"{base}/api/eval/demo/refund", headers=d_hdr, body={"scenario": "ineligible"})
        rf1_code, _, rf1_body = _req("POST", f"{base}/api/eval/demo/refund", headers=d_hdr, body={"scenario": "eligible"})
        d1, o1 = _refund_decision(rf1_code, rf1_body)
        d2, o2 = _refund_decision(rf2_code, rf2_body)
        add("Reference agent", "Demo eligible refund (order 1001)",
            rf1_code == 200 and d1.startswith("Decision grounded in ") and o1.get("status") == "refunded" and o1.get("refundable") is False,
            f"HTTP {rf1_code} {rf1_body[:200]}")
        add("Reference agent", "Demo ineligible refund (order 9999)",
            rf2_code == 200 and d2.startswith("Order is not eligible for a refund") and o2.get("order_id") == "9999" and o2.get("status") == "missing" and o2.get("refundable") is False,
            f"HTTP {rf2_code} {rf2_body[:200]}")
        add("Reference agent", "Eligible and ineligible refund decisions differ",
            bool(d1) and bool(d2) and d1 != d2 and o1.get("status") != o2.get("status"),
            f"eligible={o1.get('status')} ineligible={o2.get('status')}")

        # Demo dashboard traces
        db_code, _, db_body = _req("GET", f"{base}/api/eval/demo/dashboard", headers=d_hdr)
        db_json = _json_or_none(db_body) or {}
        add("Observability", "Demo dashboard traces recorded", db_code == 200 and (db_json.get("requests") or 0) >= 1, f"HTTP {db_code} requests={db_json.get('requests')}")
    else:
        skip("Public demo", "Create demo session", f"HTTP {d_code} (rate-limited or unavailable)")

    # --- Minimal Live Sarvam checks (only in --mode live) ---
    if mode != "live":
        skip("Gateway API (live)", "Live Sarvam chat/stream/tools/cache/PII", "Run with --mode live to execute minimal Sarvam calls")
        return results

    if not g_key:
        add("Gateway API (live)", "Live team key", False, "Could not create test team")
        return results

    live_hdr = {"Authorization": f"Bearer {g_key}"}
    if chaos_skip:
        live_hdr["X-Tomato-Chaos"] = f"fail-provider={chaos_skip}"

    results.extend(_live_checks(
        base, live_hdr, max_tokens=max_tokens, timeout=timeout,
        sarvam_model=sarvam_model, sarvam_model_2=sarvam_model_2,
    ))
    return results


def main() -> int:
    parser = argparse.ArgumentParser(description="Verify Tomato AI Platform public and live Sarvam features.")
    parser.add_argument("--base-url", default=DEFAULT_BASE_URL, help="Target origin URL")
    parser.add_argument("--mode", choices=("public", "live"), default="public", help="public (zero model cost) or live (minimal Sarvam calls)")
    parser.add_argument("--max-tokens", type=int, default=DEFAULT_MAX_TOKENS, help="max_tokens for live Sarvam calls (default 2048)")
    parser.add_argument("--timeout", type=float, default=DEFAULT_LIVE_TIMEOUT, help="timeout in seconds for each live Sarvam call (default 120)")
    parser.add_argument("--only", nargs="+", choices=("chat", "stream", "tools", "second-model", "pii"), help="run only the selected live checks, without the public checks")
    parser.add_argument("--sarvam-model", default=SARVAM_PRIMARY, help="Primary Sarvam model id")
    parser.add_argument("--sarvam-model-2", default=SARVAM_SECONDARY, help="Secondary Sarvam model id")
    parser.add_argument("--chaos-skip-provider", default="", help="Optional provider name to skip via X-Tomato-Chaos")
    args = parser.parse_args()

    if args.max_tokens <= 0 or args.timeout <= 0:
        parser.error("--max-tokens and --timeout must be positive")
    if args.only:
        if args.mode != "live":
            parser.error("--only requires --mode live")
        results = run_selected_live(
            args.base_url, set(args.only), max_tokens=args.max_tokens, timeout=args.timeout,
            sarvam_model=args.sarvam_model, sarvam_model_2=args.sarvam_model_2,
            chaos_skip=args.chaos_skip_provider,
        )
    else:
        results = run_checks(
            args.base_url,
            args.mode,
            max_tokens=args.max_tokens,
            timeout=args.timeout,
            sarvam_model=args.sarvam_model,
            sarvam_model_2=args.sarvam_model_2,
            chaos_skip=args.chaos_skip_provider,
        )
    passed = sum(1 for r in results if r.status == "PASS")
    failed = sum(1 for r in results if r.status == "FAIL")
    skipped = sum(1 for r in results if r.status == "SKIP")
    for r in results:
        print(f"[{r.status:4s}] {r.criterion} :: {r.name} — {r.detail}")
    print(f"\nSummary: {passed} passed, {failed} failed, {skipped} skipped")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
