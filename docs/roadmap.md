# Tomato AI Platform — solution roadmap

Hackathon build plan for the internal LLM gateway. The build starts **25 December 2026, 13:00 IST** (after noon). The scored core (phases 0–9) is done by 23:00 on 26 December. Phase 10 uses the last hour of that night. Phase 11, the Vercel public origin, finishes by **20:00 IST on 27 December 2026** (8pm). The night of the 25th, 23:00–08:00, is off the clock.

Points decide the order: ship the contract and the chaos tests first, then the features judges can see in a trace. Service boundaries, data flow, and diagrams live in [ARCHITECTURE.md](ARCHITECTURE.md). Where this roadmap and that document disagree on the public ingress, fallback model choice, budget holds, cache hit rule, or the refund-agent token map, this roadmap wins.

Times below are IST.

## Decision

| Piece | Choice | Why |
| --- | --- | --- |
| Language | Python 3.12, FastAPI | One language covers the gateway, control plane, eval runner, and refund agent. SSE and tool calls are straightforward. |
| Processes | `gateway`, `control`, `trace-worker`, `eval-runner`, `refund-agent`, `admin` | Matches the expected services. Same image, different commands. |
| Ingress | Caddy on the VM, ports 80 and 443 only. From phase 11 the URL judges open is the Vercel origin, which rewrites to that Caddy. | Judges use one origin for `/v1/*` and `/api/eval/*`. `vercel.app` cannot CNAME to a VM. |
| Deploy | One always-on VM, `docker compose`, `restart: unless-stopped`, plus a Vercel Hobby project that is only the front door | The live link has to answer in an incognito window through 31 Jan. The gateway is not a Vercel function. |
| Control data | Postgres 16 + pgvector | Teams, keys, policies, prompts, evals, traces, and embeddings in one database. |
| Hot-path state | Redis | API-key cache, RPM, budget balances, in-flight holds, circuit breaker, trace stream. |
| Queue | Redis Streams | Trace emit is one `XADD`. No extra broker. |
| Providers | xAI (`https://api.x.ai/v1`, `XAI_API_KEY`), Groq (`https://api.groq.com/openai/v1`, `GROQ_API_KEY`), Sarvam (`https://api.sarvam.ai/v2`, `SARVAM_API_KEY`), OpenAI (`https://api.openai.com/v1`, `OPENAI_API_KEY`) | All four speak the OpenAI chat API, so one HTTP adapter serves them. Chaos names: `xai`, `groq`, `sarvam`, `openai`. Each provider has its own model list and a default model per policy. |
| Embeddings | Local model (FastEmbed, MiniLM-class), weights baked into the image | Keeps cache off a third vendor and inside the team boundary. Loaded at gateway startup. |
| Admin UI | Thin server-rendered pages on `control` first; richer UI only if time remains | G1 is real, but the APIs are the score. |

Go is a later swap for the gateway process only if the tool-stream overhead target misses. Do not start in Go.

## What the judges call

Keep these shapes exact. Turn test hooks on only when `TOMATO_EVAL_HOOKS=1`. Otherwise `POST /api/eval/team` and `GET /api/eval/providers` return 404.

Judges open one origin. Caddy is the only listener on the VM. From phase 11 that origin is the Vercel URL, and Vercel rewrites to the Caddy routes below. Both of these are on that origin:

| Public path | Upstream |
| --- | --- |
| `/v1/*`, `/healthz` | `gateway:8080` |
| `/api/eval/*`, `/admin`, `/dashboard` | `control:8081` |

```
POST /v1/chat/completions
Authorization: Bearer <team api key>
```

OpenAI chat body. `stream: true` returns SSE (`text/event-stream`, `data: {chunk}`, then `data: [DONE]`). `tools` and `tool_calls` pass through. The gateway does not run tools. The refund agent does.

```
X-Tomato-Chaos: fail-provider=<name>
```

`<name>` is one of the strings from `GET /api/eval/providers`. For that request only, the named provider is a failure before any network call. The request still succeeds through the other provider, using a model id that provider lists.

- `POST /api/eval/team` with optional `{"rpm", "budget_inr", "blocked_topics"}` creates a team with one key and returns `{"api_key"}`.
- `GET /api/eval/providers` returns `{"providers": ["<name>", ...]}`: the names the chaos header accepts.
- Any model name the gateway does not know (judges send `"model": "auto"`) routes by the team's policy.

Our provider names are `xai`, `groq`, `sarvam`, and `openai`. A known model id selects the provider that lists it. Fallback sends the next provider's default model for the team policy.

## Schedule

| Day | Window (IST) | Phases | Done when |
| --- | --- | --- | --- |
| 25 Dec 2026 | 13:00–14:30 | 0 Skeleton | Public `/healthz` answers through Caddy. Migrations apply. |
| 25 Dec 2026 | 14:30–19:30 | 1 Gateway contract | Stream and tool call succeed on xAI and Groq through one bearer key. |
| 25 Dec 2026 | 19:30–23:00 | 2 Routing and breaker | Chaos returns 200 for `auto` and for a pinned model id. Breaker opens and closes in a test. |
| 26 Dec 2026 | 08:00–11:00 | 3 Budgets and RPM | Tiny `rpm` and `budget_inr` return the right 429. Stream usage matches the provider. |
| 26 Dec 2026 | 11:00–13:30 | 4 Guardrails | Phone, email, Aadhaar, PAN stay out of provider calls and logs. Grouped Aadhaar stays Aadhaar. One schema repair. |
| 26 Dec 2026 | 13:30–16:00 | 5 Traces and dashboard | A completion shows on the dashboard without the trace insert sitting on the hot path. |
| 26 Dec 2026 | 16:00–18:30 | 6 Prompt registry and evals | v1 vs v2 across two models on the eval team's own budget. Promote with no redeploy. |
| 26 Dec 2026 | 18:30–20:00 | 7 Semantic cache | Same team hits. Other team misses. An order-id change misses. A redacted message is never stored. |
| 26 Dec 2026 | 20:00–21:30 | 8 Refund agent | A refund runs only through the gateway. Phone search works from the agent token map. Traces show the token. |
| 26 Dec 2026 | 21:30–23:00 | 9 Judge script and deploy | Compose is up on the VM. One public origin. Automated brief checks are green. |
| 26 Dec 2026 | 23:00–24:00 | 10 Load test, admin, shadow, MCP | Tool-stream overhead and cache-lookup p95 are both in the README. MCP answers who spent the most yesterday. |
| 27 Dec 2026 | by 20:00 | 11 Vercel public origin | `https://….vercel.app` answers `/healthz` and the same routes as Caddy. `PUBLIC_ORIGIN` is that URL. Compose stays on the VM. |

Slip rule: if a phase misses its window, cut scope inside that phase and keep the clock. Phase 10 is the only phase that can shrink to nothing. Phases 0–9 stay on the calendar because they are the scored core. Phase 11 is the public contest link and stays on the calendar. The scored core is complete at **midnight on 26 December 2026**. The build is complete at **20:00 IST on 27 December 2026**.

## Where the hot path ends

The hot path is the work the client waits on, inside the gateway process:

1. Read the bearer key from Redis (fallback to Postgres only on snapshot miss, then fill Redis).
2. Redact PII and apply blocked topics in memory. The scan is one-way.
3. Check RPM and ₹ / token budget in Redis. Drop expired in-flight holds, then reserve.
4. Cache lookup, only when the request is eligible. Tool turns, and any text that contains a PII placeholder, skip the embedding and skip pgvector.
5. Pick a provider from the team policy and the breaker, then pick a model id that provider lists.
6. Proxy the provider stream to the client, with retry and fallback before the first token.
7. Reconcile the hold to the provider's token counts. Copy `max_tokens` from the reserved output cap on the way out.
8. Best-effort `XADD` of a redacted trace event, 5 ms budget. On failure, increment `trace_enqueue_dropped` and still return success.

The hot path ends when the gateway closes the client response. The trace worker, Postgres trace insert, eval runner, cache fill, and admin UI are off the path. A down worker cannot stall a completion.

A warm tool-bearing request does not touch Postgres. A warm cache-eligible request adds one local embed and one indexed `team_id` nearest-neighbor query. That query is the only Postgres read on that path. The full picture is in [ARCHITECTURE.md](ARCHITECTURE.md), with the overrides in this file.

## Phases

Each phase has a window and an exit check. Do not start the next phase with the previous check red. If a window slips, drop nice-to-have detail inside the phase and hold the calendar date.

### Phase 0 — Skeleton

**When:** 25 December 2026, 13:00–14:30 IST.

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
deploy/Caddyfile
docker-compose.yml
```

Compose brings up Postgres (pgvector image), Redis, gateway, control, worker, and Caddy. Every service uses `restart: unless-stopped`. Only Caddy publishes ports, 80 and 443. Gateway, control, and Redis stay on the Docker network.

`.env.example` lists `XAI_API_KEY`, `GROQ_API_KEY`, `SARVAM_API_KEY`, `OPENAI_API_KEY`, `USD_INR`, `DATABASE_URL`, `REDIS_URL`, `TOMATO_EVAL_HOOKS`, `PUBLIC_ORIGIN`.

Exit: `GET /healthz` on the public origin returns the gateway check. Control's own `/healthz` is green on the Docker network. Empty migration applies.

### Phase 1 — Gateway contract (M1, 15)

**When:** 25 December 2026, 14:30–19:30 IST.

- `POST /v1/chat/completions` non-streaming and streaming.
- Message roles `system`, `user`, `assistant`, `tool`. Tool definitions and `tool_calls` deltas.
- Bearer key resolves to a team. Unknown key → 401. Missing key → 401.
- Provider adapter: `name`, `base_url`, `api_key`, `models[]`, `default` per policy, `timeout_s`.
- Seed four providers from the catalog below. `GET /api/eval/providers` returns `xai`, `groq`, `sarvam`, `openai`.
- Every streaming call sends `stream_options: {"include_usage": true}` and reads `usage` from the final chunk.
- `model: "auto"` and any unknown model follow the team default policy (phase 1 policy can be a fixed order: xAI, Groq, Sarvam, OpenAI) and send that provider's default model.
- A known model id is sent only to a provider whose `models` list contains it.

Exit: one scripted stream and one tool round-trip against each provider, through the public origin, with a key created by `POST /api/eval/team`. The stream's stored usage equals the provider usage chunk.

### Phase 2 — Routing, fallback, breaker (M2, 15)

**When:** 25 December 2026, 19:30–23:00 IST.

Team policy is one of `cheapest`, `fastest`, `best_quality`.

| Policy | Order |
| --- | --- |
| cheapest | Lowest configured ₹ per 1K output tokens, then input price. |
| fastest | Lowest rolling p50 time-to-first-token in Redis. Cold start uses a static seed (Groq first). |
| best_quality | Static rank seeded from eval scores. xAI first until an eval run writes a rank. |

Fallback chain is the rest of that order. Sarvam and OpenAI use the ids and defaults below. Prices are the vendor list price: Sarvam in ₹ per 1M tokens, OpenAI in USD per 1M tokens. The gateway stores ₹ per 1K. Sarvam divides by 1000. OpenAI multiplies by `USD_INR` from the environment, then divides by 1000. xAI and Groq ids are still copied from their docs at implementation time; their policy roles stay `best_quality` (xAI, until an eval writes a rank) and `fastest` cold start (Groq).

```yaml
sarvam:                          # https://api.sarvam.ai/v2  Bearer SARVAM_API_KEY
  models:
    - sarvam-105b                # ₹10 / ₹25 per 1M
    - sarvam-105b-conversations  # ₹10 / ₹25 per 1M
    - glm5.3-flash               # ₹13.5 / ₹45 per 1M
    - gemma4                     # ₹35 / ₹90 per 1M
    - deepseekv4.1-flash-1214    # ₹14 / ₹55 per 1M
    - deepseekv4.1-flash-1017    # ₹14 / ₹55 per 1M
    - deepseekv4.1-flash-1017-interactive  # high-throughput deploy of the 1017 checkpoint
    - glm5.3                     # ₹126 / ₹390 per 1M
    - qwen38-27b                 # ₹18 / ₹230 per 1M
  default:
    cheapest: sarvam-105b
    fastest: deepseekv4.1-flash-1017-interactive
    best_quality: sarvam-105b
openai:                          # https://api.openai.com/v1  Bearer OPENAI_API_KEY
  models:
    - gpt-6-luna                 # $0.10 / $0.50 per 1M
    - gpt-6.1-terra              # $1 / $5 per 1M
    - gpt-6.2-sol                # $2 / $10 per 1M
    - gpt-6.3-astra              # $8 / $40 per 1M
  default:
    cheapest: gpt-6-luna
    fastest: gpt-6.1-terra
    best_quality: gpt-6.3-astra
```

Speech, embedding, image, and decision-only ids stay off this list. Sarvam's provisioned models (`deepseekv4-pro`, `kimi-k3.1-pro`) stay off it too, because a key without that entitlement is rejected.

Resolve the outbound model only after the provider is chosen:

1. Drop the provider named by `X-Tomato-Chaos`.
2. Skip a provider whose breaker is open.
3. If the requested id is in that provider's `models`, send it.
4. If the id is `auto`, unknown, or listed only by the other vendor, send this provider's `default` for the team policy.

A known model id still chooses the primary: start with the provider that lists it. The pin is which provider goes first. It is not a license to forward that string to the other vendor.

Retries, same provider, only before the first token reaches the client:

- Retry on provider 429, 5xx, connect error, and timeout.
- A 400 whose body says the model does not exist retries once with that provider's policy default, then counts as failure for this request and moves on.
- Max 2 retries. Backoff 200 ms, then 800 ms, plus jitter. Honor `Retry-After` when it is shorter than the remaining deadline.
- Do not retry other 4xx.
- After retries, mark that provider failed for this request and call the next one, with a model id from step 3 or 4.
- Once any token was streamed to the client, do not call another provider. Emit an error event and record the trace. A second model would duplicate a partial answer.

Circuit breaker, shared in Redis, key `breaker:<provider>`:

- Window 30 s. States `closed`, `open`, `half_open`.
- Open when there are at least 5 outcomes and the failure rate is at least 50%.
- Open duration starts at 30 s and doubles up to 5 min.
- While open, skip the provider.
- When the open window ends, one probe (`SET NX breaker:<provider>:probe`) is allowed.
- Probe success closes the breaker and clears the window. Probe failure reopens it with the longer duration.

Chaos failures are request-scoped. They do not increment breaker counters and they do not write probe state. The header exists so a judge can force a fallback on one call without taking the provider down for the next team.

Exit: with `X-Tomato-Chaos: fail-provider=xai`, a completion still returns 200 from Groq, and the following request without the header still uses xAI when the policy prefers it. Swap the provider name and repeat. Repeat both with a model id pinned to the failed provider: the answering provider is the other one, and the outbound model id is in that provider's `models` list. A real timeout (short deadline against a black-holed address in tests) trips the breaker; after the cooldown a successful probe closes it.

### Phase 3 — Budgets and RPM (M3, 10)

**When:** 26 December 2026, 08:00–11:00 IST.

- Per key: requests per minute, sliding window in Redis. Default from the team, overridable by the eval hook's `rpm`.
- Per team: a token balance and an INR balance. The eval hook's `budget_inr` is the remaining cap the tests will exhaust. It does not refill. A team created from the admin UI refills to its configured cap when a reserve finds `window_start` older than 24 h. Refill runs inside the reserve script. The balance key itself has no TTL.
- Redis: `budget:<team>:inr` and `budget:<team>:tokens` hold the remaining amounts. `inflight:<team>` is a sorted set, member `request_id`, score `expiry unix ms`. A small hash `inflight:<team>:<request_id>` holds the reserved milli-rupees and tokens.
- Before the provider call, drop expired holds, then reserve a conservative estimate (input tokens from a local count, output cap from `max_tokens` or a default of 512). Available is `balance - sum(unexpired holds)`. If the reserve does not fit, return 429 and do not call a provider. Expiry is the request deadline plus 30 s. A crashed gateway releases the hold when that score passes, on the next reserve.
- Copy the reserved output cap into the outbound `max_tokens`.
- After the call, delete the hold and debit the provider's reported `usage.prompt_tokens` and `usage.completion_tokens`. The trace stores those two numbers.
- ₹ = input tokens × model input price + output tokens × model output price. Prices live in a table next to the provider config, in INR per 1K tokens.
- Streaming: reserve up front, reconcile on the final usage chunk produced by `stream_options.include_usage`. If that chunk is missing, debit the local token count and mark `usage_source=estimated`. Prefer the provider count whenever it is present.
- 429 body, OpenAI shape:

```json
{"error": {"message": "Team budget exceeded", "type": "budget_exceeded", "code": "budget_exceeded"}}
```

RPM uses `type` `rate_limit_exceeded`. Include `Retry-After` on RPM 429s.

Exit: a team created with a tiny `rpm` and a tiny `budget_inr` receives 429 with the matching type. A normal streaming call's stored token totals equal the provider usage payload. A request that dies at a 1 s deadline leaves a hold; after that hold expires, a later request that fits the remaining balance returns 200.

### Phase 4 — Guardrails (M5, 12)

**When:** 26 December 2026, 11:00–13:30 IST.

Run on the way in, before cache lookup and before any provider. Persist and log only the redacted text. The gateway replacement is one-way. The refund agent keeps the reversible map, and that map is phase 8.

Scan the raw text once. Keep non-overlapping spans in this priority order: email, then PAN, then Aadhaar, then phone. Aadhaar is matched before the phone pattern, so a 12-digit number written in groups is not consumed as a mobile. Replace each kept span and run the same function over the outbound vendor body, tool results, and the trace payload.

| Priority | Class | Pattern | Replacement |
| --- | --- | --- | --- |
| 1 | Email | standard mailbox | `[EMAIL]` |
| 2 | PAN | `[A-Z]{5}[0-9]{4}[A-Z]` | `[PAN]` |
| 3 | Aadhaar | 12 digits, first digit 2–9, optional single spaces or hyphens | `[AADHAAR]` |
| 4 | Phone | Indian mobile, optional `+91` or leading `0`, 10 digits starting 6–9 | `[PHONE]` |

A second pass is stable: `[EMAIL]`, `[PAN]`, `[AADHAAR]`, and `[PHONE]` match none of the four patterns. Numbered agent tokens such as `[PHONE_1]` also match none of them, so the gateway leaves those tokens in place.

Blocked topics come from the team (`blocked_topics` on the eval hook, also editable later). Case-insensitive substring on user and system text. Hit → 400 `policy_violation`, no provider call, no cache write.

JSON schema: when the request sets `response_format` to a JSON schema, buffer the provider output, validate, and on failure send one repair call that includes the schema and the validator errors. Return the repaired body, or the original plus an error field if the repair is still invalid. For `stream: true`, buffer, repair, then emit one clean SSE sequence so the client never sees broken JSON. The repair call goes through the same redaction.

Exit: a prompt containing a phone, email, Aadhaar, and PAN shows only placeholders in the outbound provider body and in the trace. An Aadhaar written as four-digit groups is stored as `[AADHAAR]`. A blocked topic never reaches a provider. An invalid JSON answer is repaired once.

### Phase 5 — Traces and dashboard (M7, 10)

**When:** 26 December 2026, 13:30–16:00 IST.

Stream `traces`, `MAXLEN ~ 100000`. Worker batches inserts.

One row per request:

- `request_id`, `team_id`, `key_id`
- `requested_model`, `outbound_model`, `policy`, `provider`, `fallback_from`
- `prompt_tokens`, `completion_tokens`, `inr`, `usage_source`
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

Exit: one completion produces one trace without the client latency depending on the trace insert. The dashboard shows that call under the right team, with token totals from the provider usage chunk.

### Phase 6 — Prompt registry and evals (M6, 12)

**When:** 26 December 2026, 16:00–18:30 IST.

Tables: `prompts`, `prompt_versions`, `eval_datasets`, `eval_cases`, `eval_runs`, `eval_results`.

- A version has a template with `{{variables}}`, a status (`draft` or `active`), and a schema.
- The gateway resolves `prompt: {name, variables}` if we add that field, and also resolves an active version when `model` is `auto` and the team policy names a prompt. Keep the OpenAI body valid either way: a header `X-Tomato-Prompt: <name>@<version|active>` is enough and does not break clients that only send messages.
- Promote = flip which version is `active` in Postgres and refresh the Redis snapshot. No process restart.

Eval run, one job:

- Input: dataset id, prompt version A, prompt version B, two model ids.
- Seed an eval team whose key is used only by the runner. Give that team a high `budget_inr` and a high token cap. Judge teams created by `POST /api/eval/team` are never reused for these runs.
- The runner calls the gateway with the eval team's key (so guardrails, budgets, and traces apply). Each model id is sent only if a provider lists it; otherwise the runner sends `auto`.
- Record accuracy (exact match against `expected`, or a judge prompt if expected is absent), latency, and ₹ for each case.
- Store a comparison row: accuracy, mean latency, total ₹, per version, per model.

Exit: v1 and v2 of one prompt run on xAI and Groq. Promoting v2 changes the next gateway call with no redeploy. The eval team's balance still covers a second run.

### Phase 7 — Semantic cache (M4, 8)

**When:** 26 December 2026, 18:30–20:00 IST.

FastEmbed is loaded during gateway startup. The image contains the model weights, so the first lookup does not download anything.

Cache only when all of these hold:

- Temperature is 0 or omitted.
- The request has no `tools`.
- The redacted text contains no `[PHONE]`, `[EMAIL]`, `[AADHAAR]`, `[PAN]`, or numbered agent token.
- The response finished with assistant text, not a tool call and not an error.
- The team allows caching (default on, TTL default 10 minutes).

A request that fails any of those checks is a miss. It does not call the embedder and it does not query pgvector. Tool traffic and redacted traffic therefore stay off Postgres.

Entry identity, all exact, before similarity counts:

- `team_id`
- policy or pinned model
- system-prompt hash (or prompt version id)
- response-schema hash

Serve a row only when all of the following are also true:

- Cosine similarity of the top hit is at least the team threshold (default **0.97**).
- Token-set Jaccard of the redacted user text against the stored user text is at least **0.98**. An order id, amount, or name change fails this check even when the embeddings are close.
- If the second neighbor also clears 0.97 and its answer text differs from the top hit, the lookup is a miss.

Namespace every vector by `team_id`. The cache row stores `prompt_tokens`, `completion_tokens`, and `inr` from the provider call that produced it. A hit reserves that stored cost, replays the completion as a normal JSON body or as SSE, then reconciles the hold to those stored figures and sets `cache_hit=true`. Cache writes happen after the response, on the worker side or as a background task that cannot fail the request.

Exit: the same redacted question twice for one team is a hit, and the second trace's token totals equal the stored provider usage. The same question for another team is a miss. "Refund order 1001" does not hit a stored "refund order 1002". A question that contained a phone is a miss on both calls. Hit rate shows on the dashboard.

### Phase 8 — Refund agent (M8, 8)

**When:** 26 December 2026, 20:00–21:30 IST.

Mock orders in Postgres: `id`, `customer_name`, `phone`, `email`, `amount_inr`, `status`, `refundable`.

Tools, executed only inside the agent:

- `get_order(order_id)`
- `search_orders(phone)`
- `issue_refund(order_id, reason)` — writes the mock row
- `get_refund_policy()`

The operator talks to the agent, so the agent sees the raw phone before the gateway does. For each request the agent:

1. Copies the user message and replaces each sensitive span with a numbered token (`[PHONE_1]`, `[EMAIL_1]`). The map `{token → raw}` stays in memory for that request only.
2. Sends the tokenized messages to the gateway. Gateway patterns do not match those tokens, so the vendor body and the trace keep the token.
3. When the model calls `search_orders` with `[PHONE_1]`, substitutes the raw phone from the map and queries the mock table.
4. Masks phone and email on the tool result before that result goes back through the gateway. The model receives `order_id`, `status`, `amount_inr`, and `refundable`.

The map is never written to logs, Redis, Postgres, or the trace. The gateway remains the one-way backstop for any span the agent left raw.

The agent loop is tool-calling against `POST /v1/chat/completions` on the gateway. It has its own team and key. It never holds `XAI_API_KEY`, `GROQ_API_KEY`, `SARVAM_API_KEY`, or `OPENAI_API_KEY`.

Exit: "refund order 1001" returns a decision grounded in the mock row, and the dashboard shows the agent's traces (model calls, tokens, ₹, provider). A phone search finds the seeded order. The outbound provider body and the trace contain `[PHONE_1]`, not the digits.

### Phase 9 — Judge script and deploy

**When:** 26 December 2026, 21:30–23:00 IST. Scored gateway scope ends here. The public contest link is phase 11.

Automated tests in `tests/` hit `PUBLIC_ORIGIN` only:

- stream and tools
- unknown model and `auto`
- chaos for each provider name, response still 200
- chaos with a model id pinned to the failed provider, response still 200, outbound model id belongs to the provider that answered
- rpm 429 and budget 429
- streaming usage equals provider usage
- an expired in-flight hold no longer blocks a fitting request
- PII absent from the recorded outbound body
- a grouped Aadhaar is `[AADHAAR]`, not `[PHONE]`
- blocked topic
- schema repair
- cache isolation, exact-text hit, order-id miss, redacted-text miss
- prompt promote
- eval comparison has both versions and both models, on the eval team's key
- trace row exists and the dashboard query returns it
- `POST /v1/chat/completions` and `POST /api/eval/team` both answer on the same origin

`docker compose up` on the VM is the deploy. Caddy is the public listener. README keeps the intro section and gains a run section: public origin, env vars, hook flag, provider names, the model-default table, and later the two load-test numbers. Vendor keys stay in the host `.env`.

### Phase 10 — Load test, admin, shadow, MCP

**When:** 26 December 2026, 23:00–24:00 IST. This is the only phase that may shrink. The scored core still ends at midnight. The public link is phase 11.

In this order:

1. **G2 load test.** 50 concurrent streams against a local mock provider that yields one token and sleeps 0. Each request includes a dummy tool definition, so the gateway skips the embedder and pgvector. Measure gateway overhead as `client_ttfb - mock_handler_time`. Target p95 under 50 ms. Publish a second line for the p95 of one cache-eligible lookup (embed plus the team-scoped query), with no 50 ms claim on that line. Put the command and both numbers in the README. If the tool-stream p95 misses, the lever is Redis pipelining for auth, RPM, and budget. The measured path already excludes pgvector because of the tool definition.
2. **G1 admin UI.** Teams, create key, set budget, set policy, set blocked topics, promote a prompt. Read-only is acceptable if time is short.
3. **G3 shadow.** Policy field `shadow_model`. After the client response is closed, the gateway fires a non-blocking copy at the provider that lists `shadow_model`, using that id or that provider's policy default. The client never sees the shadow body. The worker writes a comparison (output length, latency, ₹).
4. **Bonus MCP.** A small MCP server with one tool, `top_spend(day)`, answering "which team spent the most yesterday?" from the trace table. This is the cheapest +30. Hindi PII and online A/B wait until that tool works.

### Phase 11 — Vercel public origin

**When:** 27 December 2026, finished by 20:00 IST (8pm).

The compose stack stays on one always-on VM. This laptop is not that VM. Caddy remains the only listener on the VM. Do not run the gateway, control plane, Postgres, Redis, or the workers as Vercel functions.

A Vercel Hobby project is the public front door only:

1. The contest link is the project's `https://….vercel.app` URL. Do not attach a custom domain to the VM. `vercel.app` cannot CNAME to a VM, so the link judges open is the Vercel URL.
2. Rewrites send `/healthz`, `/v1/*`, `/api/eval/*`, `/api/prompts` and `/api/prompts/*`, `/admin`, and `/dashboard` to the VM origin. Same path, same method, same body.
3. `PUBLIC_ORIGIN` is that Vercel URL. Vendor keys stay in the VM `.env`. Vercel stores the upstream origin, not the vendor keys.
4. The VM costs nothing through 31 January. Vercel Hobby does not charge; past the included quota it pauses. Do not turn on a paid Vercel plan or a billed VM size.
5. The README run section names the Vercel URL as the public origin and says the compose stack is on the VM.

Exit: an incognito window on the Vercel URL gets the gateway `GET /healthz`. `POST /v1/chat/completions` and `POST /api/eval/team` both answer on that same URL. `PUBLIC_ORIGIN` set to that URL makes `uv run pytest tests/test_judge.py` green.

## Walkthrough answers

**Where does the hot path end?**
At the last byte of the client response. Auth, guardrails, RPM, the budget hold, routing, model resolution, and the provider proxy are on it. Tool turns and redacted texts skip the cache. Cache-eligible turns add one local embed and one indexed query before the provider call. The Redis `XADD` is attempted with a 5 ms budget and cannot fail the call. Trace insert, eval, cache fill, and the admin UI are off it.

**How does the circuit breaker open and close?**
It opens per provider when a 30 s window has at least 5 outcomes and a failure rate of at least 50% (429, 5xx, timeout, connect error). It stays open 30 s, doubling to 5 min. Then a single probe runs. Success closes and clears the window. Failure reopens. Chaos headers never touch these counters. Fallback always sends a model id the next provider lists.

**How do you stop the cache from serving a wrong answer?**
Team id, model or policy, system-prompt hash, and response-schema hash must match exactly. Tool turns are never cached. Temperature must be 0 or omitted. Any PII placeholder is a miss and is not stored. Cosine similarity must clear 0.97, and the token-set Jaccard of the redacted user text must clear 0.98, so an order id or amount change misses. If a second neighbor also clears 0.97 and its answer differs, the lookup is a miss.

**What breaks first at 10× traffic?**
On tool and agent traffic, vendor quota breaks first. That traffic never touches Postgres. The breaker shifts it onto the surviving provider, which 429s next. After that, one gateway process saturates on SSE fan-out, and the trace stream backs up inside Redis until `MAXLEN` trims it. Cache-eligible traffic is the exception: each request pays one local embed and one indexed `team_id` query, and at 10× of that traffic the embedder saturates before Postgres. The lever is more gateway replicas, each with the local model already loaded, plus a cheaper primary in the team policy. Clients see 429s from RPM and budgets, not an unbounded in-memory queue.

## Out of scope for the first demo

- Multi-region active-active.
- Training or fine-tuning.
- Hindi PII, until the bonus slot is free.
- A second vector database. pgvector is the cache.
- Signing commits. This clone has `commit.gpgsign=false` locally because the SSH passphrase is unavailable.
- Running the gateway, Postgres, Redis, or the workers as Vercel functions. Vercel is the public front door only (phase 11). The process set still needs a VM.

## Build order on one page

| Phase | Finish | Work |
| --- | --- | --- |
| 0 | 25 Dec, 14:30 | Compose, Caddy on 443, migrations, health. |
| 1 | 25 Dec, 19:30 | Chat completions, stream with usage, tools, four providers, bearer keys, `auto`. |
| 2 | 25 Dec, 23:00 | Policies, per-provider model defaults, retry, fallback, breaker, chaos header. |
| 3 | 26 Dec, 11:00 | RPM, INR and token balances, expiring holds, provider usage reconcile, 429s. |
| 4 | 26 Dec, 13:30 | Priority PII scan, blocked topics, one schema repair. |
| 5 | 26 Dec, 16:00 | Async traces and the p50 / p95 / error / spend page. |
| 6 | 26 Dec, 18:30 | Prompt versions, eval v1 vs v2 on the eval team's budget, promote. |
| 7 | 26 Dec, 20:00 | Semantic cache: Jaccard gate, no PII rows, stored usage on a hit. |
| 8 | 26 Dec, 21:30 | Refund agent, request-scoped token map, gateway-only vendor calls. |
| 9 | 26 Dec, 23:00 | Judge tests against one public origin. README run steps. |
| 10 | 26 Dec, 24:00 | Tool-stream overhead, cache-lookup p95, admin UI, shadow, MCP spend tool. |
| 11 | 27 Dec, 20:00 | Vercel Hobby front door. Compose stays on a free always-on VM. `PUBLIC_ORIGIN` is the `*.vercel.app` URL. |

## Phase 12 — Free public launch through Vercel until 31 January 2027

**Planned:** 27 December 2026. The goal is a public `https://….vercel.app` URL that remains available through **31 January 2027, 23:59 IST**, costs nothing, and does not depend on the user's laptop or any other local host. Provider limits below were checked against official documentation on 27 December 2026; recheck them before creating resources.

### Chosen deployment: Render, Neon, Upstash, and Vercel

**Approved 27 December 2026.** The user cannot complete Oracle Cloud card verification, so this deployment supersedes the earlier Oracle VM plan below. The target is a public working link by **17:00 IST on 27 December 2026**, remaining free through **31 January 2027, 23:59 IST**.

`Vercel Hobby → one free Render web service → Neon Postgres + Upstash Redis`

1. **Neon:** use the Free organization and a Postgres 16 project. The project `tomato-ai-platform` (`weathered-boat-99797734`) was created in AWS Singapore (`aws-ap-southeast-1`), with database `tomato` and 0.25 CU compute. pgvector is available. The application applies migrations at startup. Keep scale-to-zero enabled.
2. **Upstash:** create one Free Redis database in Singapore. Use its TLS Redis TCP URL (`rediss://...`), not the REST URL.
3. **Render:** create one Free web service in Singapore from `render.yaml`, using `Dockerfile.render`. Set `DATABASE_URL` to Neon's direct connection string, `REDIS_URL` to Upstash, `GROQ_API_KEY` to a Groq free-plan key, and `PUBLIC_ORIGIN`. Render generates the admin and judge tokens. Do not add paid-provider keys or payment methods.
4. **Vercel:** create a Hobby project with root directory `deploy/vercel`. Generate its rewrites with `python3 scripts/vercel_config.py --origin https://<render-service>.onrender.com`, deploy, and disable Deployment Protection for the production URL. Set Render's `PUBLIC_ORIGIN` to the stable Vercel production URL.
5. Verify health, authentication, chat, streaming, cache, traces, evaluations, and the refund agent through the Vercel URL.

The Render service runs the gateway, control plane, trace worker, eval runner, refund agent, and private verification mock in one process and listens on Render's `PORT`. FastEmbed remains enabled. Admin access and the refund endpoint `POST /api/agent/refund` require authentication because Render Free has no SSH access. The MCP spend tool is not exposed publicly.

The combined workers run at startup and whenever a request creates a trace or evaluation. They do not poll Postgres or Redis while idle, allowing Neon to scale to zero. Failures are retried with backoff. Acknowledged traces are deleted from Redis to limit Upstash storage.

Render Free sleeps after 15 minutes without inbound traffic. The next request wakes it, usually in about a minute, so the link remains usable without the laptop but is not guaranteed to respond immediately after idle periods. Allowing the service to sleep also saves Render hours. An optional external monitor can request `/healthz`, which does not query either database; continuous operation would use most of the 750 monthly free hours. Neon Free has 100 CU-hours per month, equivalent to 400 active hours at 0.25 CU. Upstash Free has 500,000 commands per month. Monitor usage weekly and do not upgrade if a limit is reached.

### Previous Oracle VM plan (superseded)

### Recommendation

Run the existing Docker Compose stack on **one Oracle Cloud Infrastructure Always Free Ampere A1 VM**, with **Vercel Hobby** as the public front door. Use **Groq's free plan** for live model calls.

`Vercel Hobby (*.vercel.app) → HTTPS → Caddy on Oracle VM → gateway / control → Postgres + pgvector and Redis`

This is the most practical free setup for this application: the gateway streams SSE responses and loads FastEmbed at startup, and the trace worker and eval runner are long-running processes. Oracle provides enough memory to run all of them together without sleeping. The existing Caddy configuration already obtains a free Let's Encrypt certificate for the VM's public IP, so no custom domain is needed.

| Component | Placement |
| --- | --- |
| Public URL | Vercel Hobby, static project in `deploy/vercel`. External rewrites forward the existing paths to the VM over HTTPS. No backend functions and no vendor keys on Vercel. |
| Ingress | Caddy on the VM, the only application listener published on ports 80 and 443. Port 443 uses the Let's Encrypt IP certificate; port 80 redirects to HTTPS and serves ACME challenges. |
| Gateway | VM container with `CACHE_EMBED=fastembed`. Keep the MiniLM model baked into the image and preserve SSE streaming. |
| Control, admin, dashboard | VM container, reached through Caddy. |
| Trace worker | Continuously running VM container consuming Redis Streams. |
| Eval runner and refund agent | Add both to Compose on the VM, with `GATEWAY_URL=http://gateway:8080`. Neither receives vendor keys. |
| Postgres 16 + pgvector | VM container using `pgvector/pgvector:pg16`, on a persistent Docker volume. |
| Redis Streams | VM container with persistent storage, on the private Compose network. |
| MCP spend tool | Keep private on the VM; run it over SSH when needed. Do not publish it. |
| Model provider | Groq free plan. Leave paid-provider keys empty. |

### Free-tier comparison

| Option | Current free limits and constraints | Assessment |
| --- | --- | --- |
| **Oracle Cloud Always Free** | Ampere A1: 1,500 OCPU hours and 9,000 GB hours per month, equivalent to 2 OCPUs and 12 GB RAM for an Always Free tenancy. 200 GB combined boot and block storage; use the default 50 GB boot volume. 10 TB outbound data per month. Object Storage: 20 GB combined after the trial. Resources must be in the home region. Signup requires a credit or debit card for verification; Oracle may place a temporary authorization hold. | **Recommended.** Always Free resources continue after the 30-day trial. No request-based sleeping. Oracle may reclaim idle instances, and A1 capacity can be unavailable in some regions. |
| **Google Cloud e2-micro** | One e2-micro per month in Oregon, Iowa, or South Carolina; 30 GB-months standard persistent disk; 1 GB monthly outbound transfer from North America. | Too small for the full stack with FastEmbed. Google requires a payment method for signup. When a Google free trial ends without upgrading, resources stop; continuing on a paid billing account can incur charges above free limits. |
| **Render Free** | Web service: 0.1 CPU and 512 MB RAM. Sleeps after 15 minutes without inbound traffic and takes about one minute to wake. 750 free instance hours per workspace per month. Filesystem is ephemeral. No free background workers. Free Postgres is 1 GB and expires after 30 days. Free Key Value is in-memory only. Render can bill bandwidth or build overages if a payment method is attached. | Not suitable as the primary always-on deployment. January has 744 hours, so one continuously running service would nearly exhaust the monthly hours. |
| **Neon Free + Upstash Free** | Neon: 100 CU-hours per project, 1 GB storage per project, 5 GB public transfer; compute sleeps after 5 minutes. Supports pgvector. Upstash Redis: 1 free database, 250 MB data, 500K commands and 10 GB bandwidth per month. | Usable managed storage for a no-VM demo, but continuous worker polling would consume database compute and Redis commands. |
| **Cloudflare Containers** | Containers are not available on the Workers Free plan. | Not a free option for this stack. |
| **Koyeb Free** | One free instance per organization, 512 MB RAM, 0.1 vCPU, 2 GB SSD. | Too small for the combined services and embeddings. |
| **Vercel Hobby** | 100 GB Fast Data Transfer, 10 GB Fast Origin Transfer, and 1,000,000 CDN requests per month. Functions: 300 seconds maximum, 4 CPU-hours, 360 GB-hours, 1,000,000 invocations. Proxied request timeout: 120 seconds. Hobby is for personal, non-commercial use. | **Recommended front door only.** Exceeding a limit pauses the affected feature; Vercel says a paused Hobby team does not resume automatically when the waiting period ends. |

Sources: [Oracle Always Free](https://docs.oracle.com/en-us/iaas/Content/FreeTier/freetier_topic-Always_Free_Resources.htm), [Oracle Free Tier FAQ](https://www.oracle.com/cloud/free/faq/), [Google Cloud free features](https://docs.cloud.google.com/free/docs/free-cloud-features), [Google Cloud free FAQ](https://docs.cloud.google.com/free/docs/frequently-asked-questions), [Render Free](https://render.com/docs/free), [Render compute plans](https://render.com/docs/compute-plans), [Neon plans](https://neon.com/docs/introduction/plans), [Neon pgvector](https://neon.com/docs/extensions/pgvector), [Upstash Redis](https://upstash.com/pricing/redis), [Cloudflare Containers](https://developers.cloudflare.com/containers/platform/pricing/), [Koyeb instances](https://www.koyeb.com/docs/reference/instances), [Vercel Hobby](https://vercel.com/docs/plans/hobby), [Vercel limits](https://vercel.com/docs/limits).

**No-VM alternative, only if Oracle capacity is unavailable and the user cannot use another VM:** combine the gateway, control plane, trace worker, eval runner, and refund agent into one supervised Render free web service; use Neon Free for Postgres with pgvector and Upstash Free for Redis; keep Vercel in front. This avoids a VM and payment cards if no payment methods are added, but it requires substantial packaging changes, all processes share 512 MB RAM, and the service sleeps when idle. Do not run two continuously active Render services because they would share the 750-hour allowance. Treat this as a degraded demo fallback, not an equivalent always-on service.

### Required preparation and code changes

1. **Add the eval runner and refund agent to Compose.** Neither is currently a Compose service. Add `python -m eval_runner` and `python -m agent` with `restart: unless-stopped`, `DATABASE_URL`, `REDIS_URL`, and `GATEWAY_URL=http://gateway:8080`. Without `GATEWAY_URL`, these processes load the gateway in-process. Do not publish their ports. Update `tests/test_compose.py`, which currently expects six restarting services.
2. **Persist Redis.** The current Redis service has no named volume. Add a persistent volume and enable append-only persistence (`--appendonly yes`) so budgets, holds, and pending trace streams survive container recreation. Verify recovery after a restart.
3. **Replace default database credentials.** `docker-compose.yml` hardcodes the Postgres user and password `tomato`. Make the password configurable and generate a strong value on the VM. Set it before the first database initialization.
4. **Protect public administration.** `control/app.py` registers admin, dashboard, hooks, and prompt routes without an application-wide authentication check. Add authentication for admin writes, dashboard data, and prompt changes, while preserving the public endpoints judges need. Add rate limiting for the unauthenticated `POST /api/eval/team` hook so it cannot be used to exhaust free model quotas. Update the judge tests to send the required credentials.
5. **Expose the refund agent only if judges need it.** Add an authenticated `POST /api/agent/refund` route through Vercel and Caddy to the agent, or keep the agent private and invoke it over SSH. Do not publish port 8090.
6. **Configure free model access.** Store only a Groq free-plan key in the VM's `.env`. Check the account's current limits in the Groq console; limits are per organization and can change. Leave xAI, OpenAI, and Sarvam keys empty unless those accounts are confirmed to be free and cannot charge. Keep shadow traffic disabled by default because it doubles model calls.
7. **Resolve judge-test differences.** The local judge fixture uses a deterministic mock for all four providers. Its eval test pins `grok-4.7` and `openai/gpt-oss-20b`, and other tests expect mock output such as `pong`. With only Groq configured, the full public judge suite is not guaranteed to pass. Before launch, either add a free, explicitly tested public verification mode or adapt the public checks. A free option is to run a private mock provider on the VM for a separate test team or authenticated test mode, while normal traffic uses Groq. Do not route all public traffic to mocks without labeling it.
8. **Add logging and backup configuration.** Configure Docker log rotation, and add a VM systemd timer or cron job for daily backups. Update the README with the actual Vercel URL after deployment.

### Ordered launch steps

1. **Prepare the repository.** Make the changes above and run the local tests. Build the image on the ARM VM later; do not upload an x86-only image.
2. **Create or use an Oracle Cloud account.** Choose a home region with multiple availability domains if possible, preferably near the expected users. The home region cannot be changed later. Use a standard Free Tier account and **do not upgrade to Pay As You Go**. Oracle says an upgrade to paid cannot be reversed.
3. **Create the VM.** In the home region, create one `VM.Standard.A1.Flex` instance with 2 OCPUs and 12 GB RAM, an Always Free Ubuntu ARM image, the default 50 GB boot volume, a public subnet, and a public IPv4 address. Use SSH keys. If capacity is unavailable, try another availability domain or retry later; do not select a paid shape.
4. **Configure the firewall.** In the Oracle security list, allow public TCP 80 and 443. Allow TCP 22 only from the administrator's current IP when administering the VM. Add persistent OS firewall rules for 80 and 443 as well, because Oracle Ubuntu images can block them locally. Do not open 5432, 6379, 8080, 8081, or 8090.
5. **Install the runtime on the VM.** Install Docker Engine and the Docker Compose plugin, enable Docker at boot, and clone the repository from GitHub at the reviewed commit. Building on the VM avoids depending on the laptop after launch.
6. **Create the VM environment.** Copy `.env.example` to `.env`, run `chmod 600 .env`, and set the database credentials, `VM_PUBLIC_IP` to the VM's actual public IPv4, the Groq key, and `TOMATO_EVAL_HOOKS=1`. The Docker image already defaults to `CACHE_EMBED=fastembed`. Start with `docker compose up --build --wait`.
7. **Verify HTTPS.** Run `curl --fail https://<VM-public-IP>/healthz` without disabling certificate verification. Check `docker compose logs caddy` if issuance fails. Confirm that `pgvector` exists in Postgres.
8. **Deploy Vercel.** Generate the rewrites with `VM_ORIGIN=https://<VM-public-IP> python3 scripts/vercel_config.py`. Create a **Hobby** project with root directory `deploy/vercel`, then deploy `deploy/vercel` to production. Upload only that directory. Keep CDN caching disabled as configured.
9. **Set the public origin.** Use the stable production `*.vercel.app` URL, not a per-deployment preview URL. Disable Deployment Protection for that production URL so incognito visitors can open it. Set `PUBLIC_ORIGIN` in the VM's `.env` to that URL and run `docker compose up -d --wait`.
10. **Verify, then publish the link.** Complete the checks below, configure monitoring and backups, and only then share the Vercel URL.

### Verification before sharing

- With the laptop disconnected from the deployment path, open the Vercel URL in an incognito window and check `GET /healthz`.
- Through the same Vercel URL, create a team with `POST /api/eval/team`, send a normal chat completion, and confirm an SSE stream arrives incrementally and ends with `data: [DONE]`.
- Send two identical cacheable requests and confirm the semantic cache works with FastEmbed. Confirm traces appear on the dashboard and PII is redacted.
- Create an eval run and confirm the eval runner completes it. Send a refund-agent request and confirm it returns a decision.
- Run `PUBLIC_ORIGIN=<Vercel URL> uv run pytest tests/test_judge.py`. Record any failures caused by live-provider differences and resolve them according to the preparation step above.
- Confirm HTTP on the VM redirects to HTTPS, and that database, Redis, gateway, control, and agent ports are not reachable from the internet.
- Reboot the VM during a maintenance window. Confirm Docker and every container restart automatically, HTTPS still works, and existing teams, traces, and budgets remain.
- Restore a backup into a separate test database on the VM, then remove that test database.
- Check Oracle cost reports and confirm the account is still Free Tier and costs are zero.

### Preventing charges

- Keep Oracle on the Free Tier account. Do not upgrade to Pay As You Go, even if the console suggests it when capacity is unavailable. Create only resources labeled **Always Free**, in the home region. The US$300 trial credit lasts up to 30 days; do not build anything that depends on it.
- Keep Vercel on Hobby. Do not start a Pro trial or upgrade.
- Keep Groq on its free plan and do not add a payment method. Leave other vendor keys unset unless they are equally free.
- If using the no-VM fallback, do not attach payment methods to Render, Neon, or Upstash.
- Budget alerts only notify; they do not necessarily stop spending. The main protection is remaining on free accounts and not enabling paid billing.

### Maintenance through 31 January 2027

- **Continuously:** use a free external monitor such as [UptimeRobot Free](https://uptimerobot.com/free-uptime-monitoring/), which checks every 5 minutes and requires no credit card. Monitor the Vercel `https://….vercel.app/healthz` URL and enable email alerts. Five-minute checks are about 9,000 requests per month, well within Vercel's request allowance.
- **Daily, automated on the VM:** dump Postgres, back up Redis, and copy encrypted backups to Oracle Always Free Object Storage in the home region. Retain a small number of backups, for example seven daily copies, and keep total object storage far below 20 GB. Do not store `.env` in an unencrypted backup. Rotate Docker logs and remove expired cache rows if disk usage grows.
- **Weekly, and on 1 January:** check Vercel usage, Groq limits, VM CPU, memory, disk, container restarts, Redis stream backlog, backup success, and Oracle costs. Oracle may reclaim an Always Free instance when, over 7 days, CPU and network utilization are below 20% at the 95th percentile and, for A1, memory utilization is also below 20%. Watch for Oracle notices and keep restorable backups; do not upgrade to a paid account to avoid reclamation.
- **Before the Oracle trial ends:** a trial started on 27 December 2026 would end around 26 January 2027, before the required end date. Confirm every resource is Always Free before that date.
- **Certificate renewal:** Let's Encrypt IP certificates last 160 hours. Caddy renews them automatically. Keep ports 80 and 443 open and preserve the `caddy-data` volume. Check the certificate weekly.
- **Updates:** back up before each update, deploy a known commit, and rerun the smoke checks. Roll back to the previous commit if checks fail. Never run `docker compose down -v` on the VM.
- **If the public IP changes:** update `VM_PUBLIC_IP`, recreate Caddy, wait for the new certificate, regenerate `deploy/vercel/vercel.json`, and redeploy Vercel. The public Vercel URL stays the same.
- **31 January 2027:** perform a final health check. After the required period, take a final backup and delete cloud resources if the app is no longer needed.

### Earlier decisions this section supersedes

- The **Decision** table's Deploy row and **Phase 9** and **Phase 11** previously left the free VM unspecified. This section selects Oracle Cloud Always Free and records its limits.
- **Phase 9** and the current Compose setup run the eval runner and refund agent outside Compose. For the public deployment, both run as supervised Compose services on the VM.
- The original provider setup allowed xAI, Groq, Sarvam, and OpenAI. The zero-cost launch uses Groq's free plan only, unless another provider is confirmed free. This changes the Phase 6 and Phase 9 expectation that live evaluations and chaos checks use all four providers.
- The earlier public admin and dashboard routing is retained, but administrative access must be authenticated before launch.
- The existing requirement that Vercel is only the public front door remains in force. The no-VM fallback above would also require changing that deployment design, but still would not move the backend into Vercel functions.
