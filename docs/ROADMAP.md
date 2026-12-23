# Tomato AI Platform — solution roadmap

Hackathon build plan for the internal LLM gateway. The build starts 22 December 2026 and finishes on **25 December 2026, 20:00 IST**. Mandatory work (phases 0–9) is done by 17:00 that day. Phase 10 uses the remaining window.

Points decide the order: ship the contract and the chaos tests first, then the features judges can see in a trace. Service boundaries, data flow, and diagrams live in [ARCHITECTURE.md](ARCHITECTURE.md).

Times below are IST.

## Decision

| Piece | Choice | Why |
| --- | --- | --- |
| Language | Python 3.12, FastAPI | One language covers the gateway, control plane, eval runner, and refund agent. SSE and tool calls are straightforward. |
| Processes | `gateway`, `control`, `trace-worker`, `eval-runner`, `refund-agent`, `admin` | Matches the expected services. Same image, different commands. |
| Control data | Postgres 16 + pgvector | Teams, keys, policies, prompts, evals, traces, and embeddings in one database. |
| Hot-path state | Redis | API-key cache, RPM, budget counters, circuit breaker, semantic-cache index pointer, trace stream. |
| Queue | Redis Streams | Trace emit is one `XADD`. No extra broker. |
| Providers | xAI (`https://api.x.ai/v1`, `XAI_API_KEY`) and Groq (`https://api.groq.com/openai/v1`, `GROQ_API_KEY`) | Both speak the OpenAI chat API, so one HTTP adapter serves both. Chaos names: `xai`, `groq`. Confirm model ids from current docs at implementation time. |
| Embeddings | Local model (FastEmbed, MiniLM-class) | Keeps cache off a third vendor and inside the team boundary. |
| Admin UI | Thin server-rendered pages on `control` first; richer UI only if time remains | G1 is real, but the APIs are the score. |

Go is a later swap for the gateway process only if the load test misses the overhead target. Do not start in Go.

## What the judges call

Keep these shapes exact. Turn test hooks on only when `TOMATO_EVAL_HOOKS=1`. Otherwise `POST /api/eval/team` and `GET /api/eval/providers` return 404.

```
POST /v1/chat/completions
Authorization: Bearer <team api key>
```

OpenAI chat body. `stream: true` returns SSE (`text/event-stream`, `data: {chunk}`, then `data: [DONE]`). `tools` and `tool_calls` pass through. The gateway does not run tools. The refund agent does.

```
X-Tomato-Chaos: fail-provider=<name>
```

`<name>` is one of the strings from `GET /api/eval/providers`. For that request only, the named provider is a failure before any network call. The request still succeeds through the other provider.

- `POST /api/eval/team` with optional `{"rpm", "budget_inr", "blocked_topics"}` creates a team with one key and returns `{"api_key"}`.
- `GET /api/eval/providers` returns `{"providers": ["<name>", ...]}`: the names the chaos header accepts.
- Any model name the gateway does not know (judges send `"model": "auto"`) routes by the team's policy.

Our provider names are `xai` and `groq`. A known model id pins that model, then falls back on failure.

## Schedule

| Day | Window (IST) | Phases | Done when |
| --- | --- | --- | --- |
| 22 Dec 2026 | 09:00–12:00 | 0 Skeleton | Gateway and control answer `/healthz`. Migrations apply. |
| 22 Dec 2026 | 12:00–21:00 | 1 Gateway contract | Stream and tool call succeed on xAI and Groq through one bearer key. |
| 23 Dec 2026 | 09:00–15:00 | 2 Routing and breaker | Chaos header still returns 200. Breaker opens and closes in a test. |
| 23 Dec 2026 | 15:00–21:00 | 3 Budgets and RPM | Tiny `rpm` and `budget_inr` return the right 429. Usage matches the provider. |
| 24 Dec 2026 | 09:00–13:00 | 4 Guardrails | Phone, email, Aadhaar, PAN stay out of provider calls and logs. One schema repair. |
| 24 Dec 2026 | 13:00–17:00 | 5 Traces and dashboard | A completion shows on the dashboard without Postgres sitting on the hot path. |
| 24 Dec 2026 | 17:00–21:00 | 6 Prompt registry and evals | v1 vs v2 across two models. Promote with no redeploy. |
| 25 Dec 2026 | 09:00–11:30 | 7 Semantic cache | Same team hits. Other team misses. Conflicting neighbors miss. |
| 25 Dec 2026 | 11:30–14:00 | 8 Refund agent | A refund runs only through the gateway and shows up in traces. |
| 25 Dec 2026 | 14:00–17:00 | 9 Judge script and deploy | `docker compose up` plus the automated brief checks are green. |
| 25 Dec 2026 | 17:00–20:00 | 10 Load test, admin, shadow, MCP | Numbers in the README. MCP answers who spent the most yesterday. |

Slip rule: if a phase misses its window, cut scope inside that phase and keep the date. Phase 10 is the only phase that can shrink to nothing. Phases 0–9 stay on the calendar because they are the scored core. The build is complete at **20:00 IST on 25 December 2026**.

## Where the hot path ends

The hot path is the work the client waits on, inside the gateway process:

1. Read the bearer key from Redis (fallback to Postgres only on cache miss, then fill Redis).
2. Redact PII and apply blocked topics in memory.
3. Check RPM and ₹ / token budget in Redis.
4. Cache lookup (metadata must match; similarity is only a tie-break).
5. Pick a provider from the team policy and the breaker.
6. Proxy the provider stream to the client, with retry and fallback before the first token.
7. Reconcile reserved budget to the provider's token counts.
8. Best-effort `XADD` of a redacted trace event, 5 ms budget. On failure, increment `trace_enqueue_dropped` and still return success.

The hot path ends when the gateway closes the client response. The trace worker, Postgres trace insert, eval runner, cache fill, and admin UI are off the path. A down worker cannot stall a completion. The full picture is in [ARCHITECTURE.md](ARCHITECTURE.md).

## Phases

Each phase has a window and an exit check. Do not start the next phase with the previous check red. If a window slips, drop nice-to-have detail inside the phase and hold the calendar date.

### Phase 0 — Skeleton

**When:** 22 December 2026, 09:00–12:00 IST.

Layout:

```
gateway/        hot path
control/        teams, keys, policies, prompts, eval hooks, dashboard API
worker/         trace consumer
eval_runner/    prompt/model comparison jobs
agent/          refund agent + mock orders
admin/          later UI
shared/         provider client, redaction, schemas
migrations/
tests/
docker-compose.yml
```

Compose brings up Postgres (pgvector image), Redis, gateway, control, and worker. `.env.example` lists `XAI_API_KEY`, `GROQ_API_KEY`, `DATABASE_URL`, `REDIS_URL`, `TOMATO_EVAL_HOOKS`.

Exit: `GET /healthz` on gateway and control. Empty migration applies.

### Phase 1 — Gateway contract (M1, 15)

**When:** 22 December 2026, 12:00–21:00 IST.

- `POST /v1/chat/completions` non-streaming and streaming.
- Message roles `system`, `user`, `assistant`, `tool`. Tool definitions and `tool_calls` deltas.
- Bearer key resolves to a team. Unknown key → 401. Missing key → 401.
- Provider adapter: `name`, `base_url`, `api_key`, `models[]`, `timeout_s`.
- Seed two providers. `GET /api/eval/providers` returns their names.
- `model: "auto"` and any unknown model follow the team default policy (phase 1 policy can be a fixed order: xAI then Groq).
- A known model stays on that model.

Exit: one scripted stream and one tool round-trip against each provider, through the gateway, with a key created by `POST /api/eval/team`.

### Phase 2 — Routing, fallback, breaker (M2, 15)

**When:** 23 December 2026, 09:00–15:00 IST.

Team policy is one of `cheapest`, `fastest`, `best_quality`.

| Policy | Order |
| --- | --- |
| cheapest | Lowest configured ₹ per 1K output tokens, then input price. |
| fastest | Lowest rolling p50 time-to-first-token in Redis. Cold start uses a static seed (Groq first). |
| best_quality | Static rank seeded from eval scores. xAI first until an eval run writes a rank. |

Fallback chain is the rest of that order.

Retries, same provider, only before the first token reaches the client:

- Retry on provider 429, 5xx, connect error, and timeout.
- Max 2 retries. Backoff 200 ms, then 800 ms, plus jitter. Honor `Retry-After` when it is shorter than the remaining deadline.
- Do not retry other 4xx.
- After retries, mark that provider failed for this request and call the next one.
- Once any token was streamed to the client, do not call another provider. Emit an error event and record the trace. A second model would duplicate a partial answer.

Circuit breaker, shared in Redis, key `breaker:<provider>`:

- Window 30 s. States `closed`, `open`, `half_open`.
- Open when there are at least 5 outcomes and the failure rate is at least 50%.
- Open duration starts at 30 s and doubles up to 5 min.
- While open, skip the provider.
- When the open window ends, one probe (`SET NX breaker:<provider>:probe`) is allowed.
- Probe success closes the breaker and clears the window. Probe failure reopens it with the longer duration.

Chaos failures are request-scoped. They do not increment breaker counters and they do not write probe state. The header exists so a judge can force a fallback on one call without taking the provider down for the next team.

Exit: with `X-Tomato-Chaos: fail-provider=xai`, a completion still returns 200 from Groq, and the following request without the header still uses xAI when the policy prefers it. Swap the provider name and repeat. A real timeout (short deadline against a black-holed address in tests) trips the breaker; after the cooldown a successful probe closes it.

### Phase 3 — Budgets and RPM (M3, 10)

**When:** 23 December 2026, 15:00–21:00 IST.

- Per key: requests per minute, sliding window in Redis. Default from the team, overridable by the eval hook's `rpm`.
- Per team: token budget and `budget_inr` for a rolling 24 h window unless the hook passes a total budget. The eval hook's `budget_inr` is the cap the tests will exhaust, so treat it as the active remaining cap for that team.
- Before the provider call, reserve a conservative estimate (input tokens from a local count, output cap from `max_tokens` or a default of 512). If the reserve does not fit, return 429 and do not call a provider.
- After the call, release the reserve and debit the provider's reported `usage.prompt_tokens` and `usage.completion_tokens`.
- ₹ = input tokens × model input price + output tokens × model output price. Prices live in a table next to the provider config, in INR per 1K tokens.
- Streaming: reserve up front, reconcile on the final usage chunk. If the provider omits usage, use the local token count and mark `usage_source=estimated` on the trace. Prefer the provider count whenever it is present.
- 429 body, OpenAI shape:

```json
{"error": {"message": "Team budget exceeded", "type": "budget_exceeded", "code": "budget_exceeded"}}
```

RPM uses `type` `rate_limit_exceeded`. Include `Retry-After` on RPM 429s.

Exit: a team created with a tiny `rpm` and a tiny `budget_inr` receives 429 with the matching type. A normal call's stored token totals equal the provider usage payload.

### Phase 4 — Guardrails (M5, 12)

**When:** 24 December 2026, 09:00–13:00 IST.

Run on the way in, before cache lookup and before any provider. Persist and log only the redacted text.

| Class | Pattern | Replacement |
| --- | --- | --- |
| Phone | Indian mobile, optional `+91` or leading `0`, optional spaces | `[PHONE]` |
| Email | standard mailbox | `[EMAIL]` |
| Aadhaar | 12 digits, first digit 2–9, optional spaces or hyphens | `[AADHAAR]` |
| PAN | `[A-Z]{5}[0-9]{4}[A-Z]` | `[PAN]` |

Blocked topics come from the team (`blocked_topics` on the eval hook, also editable later). Case-insensitive substring on user and system text. Hit → 400 `policy_violation`, no provider call, no cache write.

JSON schema: when the request sets `response_format` to a JSON schema, buffer the provider output, validate, and on failure send one repair call that includes the schema and the validator errors. Return the repaired body, or the original plus an error field if the repair is still invalid. For `stream: true`, buffer, repair, then emit one clean SSE sequence so the client never sees broken JSON.

Exit: a prompt containing a phone, email, Aadhaar, and PAN shows only placeholders in the outbound provider body and in the trace. A blocked topic never reaches a provider. An invalid JSON answer is repaired once.

### Phase 5 — Traces and dashboard (M7, 10)

**When:** 24 December 2026, 13:00–17:00 IST.

Stream `traces`, `MAXLEN ~ 100000`. Worker batches inserts.

One row per request:

- `request_id`, `team_id`, `key_id`
- `requested_model`, `policy`, `provider`, `fallback_from`
- `prompt_tokens`, `completion_tokens`, `inr`
- `latency_ms`, `ttft_ms`
- `cache_hit`, `pii_redactions`, `breaker_bypassed`
- `status`, `error_type`
- redacted messages (optional body, on by default for the demo)

Dashboard queries, served by control:

- latency p50 and p95
- error rate
- spend by team
- cache hit rate (filled in phase 7; show 0 until then)

A single HTML page is enough. Charts can be a table.

Exit: one completion produces one trace without the client latency depending on Postgres. The dashboard shows that call under the right team.

### Phase 6 — Prompt registry and evals (M6, 12)

**When:** 24 December 2026, 17:00–21:00 IST.

Tables: `prompts`, `prompt_versions`, `eval_datasets`, `eval_cases`, `eval_runs`, `eval_results`.

- A version has a template with `{{variables}}`, a status (`draft` or `active`), and a schema.
- The gateway resolves `prompt: {name, variables}` if we add that field, and also resolves an active version when `model` is `auto` and the team policy names a prompt. Keep the OpenAI body valid either way: a header `X-Tomato-Prompt: <name>@<version|active>` is enough and does not break clients that only send messages.
- Promote = flip which version is `active` in Postgres and refresh the Redis snapshot. No process restart.

Eval run, one job:

- Input: dataset id, prompt version A, prompt version B, two model ids.
- The runner calls the gateway with the eval team's key (so guardrails, budgets, and traces apply).
- Record accuracy (exact match against `expected`, or a judge prompt if expected is absent), latency, and ₹ for each case.
- Store a comparison row: accuracy, mean latency, total ₹, per version, per model.

Exit: v1 and v2 of one prompt run on xAI and Groq. Promoting v2 changes the next gateway call with no redeploy.

### Phase 7 — Semantic cache (M4, 8)

**When:** 25 December 2026, 09:00–11:30 IST.

Cache only when all of these hold:

- Temperature is 0 or omitted.
- The request has no `tools`.
- The response finished with assistant text, not a tool call and not an error.
- The team allows caching (default on, TTL default 10 minutes).

Entry identity, all exact:

- `team_id`
- policy or pinned model
- system-prompt hash (or prompt version id)
- tool-schema hash (always empty in v1, since tool calls are uncached)
- response-schema hash
- redacted message embedding

A hit also requires cosine similarity at or above the team threshold (default **0.97**). A neighbor above the threshold whose stored answer differs from the top hit is a miss. That is the wrong-answer brake: similar questions with different answers do not get served.

Namespace every vector by `team_id`. Replay a hit as a normal completion, including SSE. Set `cache_hit=true` on the trace. Cache writes happen after the response, on the worker side or as a background task that cannot fail the request.

Exit: the same redacted question twice for one team is a hit. The same question for another team is a miss. A question that shares most words but has a different stored answer is a miss. Hit rate shows on the dashboard.

### Phase 8 — Refund agent (M8, 8)

**When:** 25 December 2026, 11:30–14:00 IST.

Mock orders in Postgres: `id`, `customer_name`, `phone`, `email`, `amount_inr`, `status`, `refundable`.

Tools, executed only inside the agent:

- `get_order(order_id)`
- `search_orders(phone)` — phone is redacted by the gateway on the model side; the agent passes the raw id from the user into the tool locally, and only the model transcript goes through the gateway
- `issue_refund(order_id, reason)` — writes the mock row
- `get_refund_policy()`

The agent loop is tool-calling against `POST /v1/chat/completions` on the gateway. It has its own team and key. It never holds `XAI_API_KEY` or `GROQ_API_KEY`.

Exit: "refund order 1001" returns a decision grounded in the mock row, and the dashboard shows the agent's traces (model calls, tokens, ₹, provider).

### Phase 9 — Judge script and deploy

**When:** 25 December 2026, 14:00–17:00 IST. Mandatory scope ends here.

Automated tests in `tests/` that mirror the brief:

- stream and tools
- unknown model and `auto`
- chaos for each provider name, response still 200
- rpm 429 and budget 429
- usage equals provider usage
- PII absent from the recorded outbound body
- blocked topic
- schema repair
- cache isolation
- prompt promote
- eval comparison has both versions and both models
- trace row exists and the dashboard query returns it

`docker compose up` is the deploy. README keeps the intro section and gains a run section: env vars, hook flag, provider names, and later the load-test numbers.

### Phase 10 — Load test, admin, shadow, MCP

**When:** 25 December 2026, 17:00–20:00 IST. This is the only phase that may shrink. The day still ends at 20:00.

In this order:

1. **G2 load test.** 50 concurrent streams against a local mock provider that yields one token and sleeps 0. Measure gateway overhead as `client_ttfb - mock_handler_time` and end-to-end minus mock time. Target p95 under 50 ms. Put the command and the numbers in the README. If p95 misses, the first levers are Redis pipelining for auth+rpm+budget and skipping pgvector on the measured path.
2. **G1 admin UI.** Teams, create key, set budget, set policy, set blocked topics, promote a prompt. Read-only is acceptable if time is short.
3. **G3 shadow.** Policy field `shadow_model`. Gateway fires a non-blocking copy at the candidate, does not stream it to the client, and the worker writes a comparison (output length, latency, ₹).
4. **Bonus MCP.** A small MCP server with one tool, `top_spend(day)`, answering "which team spent the most yesterday?" from the trace table. This is the cheapest +30. Hindi PII and online A/B wait until that tool works.

## Walkthrough answers

**Where does the hot path end?**
At the last byte of the client response. Auth, guardrails, RPM, budget reserve, routing, and the provider proxy are on it. The Redis `XADD` is attempted with a 5 ms budget and cannot fail the call. Trace insert, eval, cache fill, and the admin UI are off it.

**How does the circuit breaker open and close?**
It opens per provider when a 30 s window has at least 5 outcomes and a failure rate of at least 50% (429, 5xx, timeout, connect error). It stays open 30 s, doubling to 5 min. Then a single probe runs. Success closes and clears the window. Failure reopens. Chaos headers never touch these counters.

**How do you stop the cache from serving a wrong answer?**
Team id, model/policy, prompt hash, and schema hash must match exactly. Tool turns are never cached. Temperature must be 0. Similarity must clear 0.97. If another neighbor over the threshold has a different answer, the lookup is a miss.

**What breaks first at 10× traffic?**
Provider quotas. Both vendors will 429 before Postgres does, because the gateway does not read Postgres on a warm request. The breaker then shifts traffic onto the surviving provider, which 429s next. After that, a single gateway process saturates on SSE fan-out, and the trace stream backs up inside Redis until `MAXLEN` trims it. Clients see 429s from RPM and budgets, not unbounded queues. The fix at that point is more gateway replicas plus a lower reserve on the expensive model, not a bigger database.

## Out of scope for the first demo

- Multi-region active-active.
- Training or fine-tuning.
- Hindi PII, until the bonus slot is free.
- A second vector database. pgvector is the cache.
- Signing commits. This clone has `commit.gpgsign=false` locally because the SSH passphrase is unavailable.

## Build order on one page

| Phase | Finish | Work |
| --- | --- | --- |
| 0 | 22 Dec, 12:00 | Compose, migrations, health. |
| 1 | 22 Dec, 21:00 | Chat completions, stream, tools, two providers, bearer keys, `auto`. |
| 2 | 23 Dec, 15:00 | Policies, retry, fallback, breaker, chaos header. |
| 3 | 23 Dec, 21:00 | RPM, ₹ and token budgets, provider usage reconcile, 429s. |
| 4 | 24 Dec, 13:00 | PII, blocked topics, one schema repair. |
| 5 | 24 Dec, 17:00 | Async traces and the p50 / p95 / error / spend page. |
| 6 | 24 Dec, 21:00 | Prompt versions, eval v1 vs v2 on two models, promote. |
| 7 | 25 Dec, 11:30 | Semantic cache with the wrong-answer brake. |
| 8 | 25 Dec, 14:00 | Refund agent through the gateway only. |
| 9 | 25 Dec, 17:00 | Judge tests and README run steps. |
| 10 | 25 Dec, 20:00 | Load-test numbers, admin UI, shadow, MCP spend tool. |
