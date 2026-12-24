# Tomato AI Platform — architecture

This is the design the roadmap builds. Scheduling lives in [roadmap.md](roadmap.md). The build finishes at midnight on 26 December 2026.

Tomato's 40 product teams stop calling LLM vendors themselves. They call one OpenAI-compatible gateway with a team API key. The gateway routes, falls back, caches, redacts, enforces budgets, and emits a trace. A control plane holds teams, keys, policies, and prompts. A refund agent is the proof that a real tool-using app can live entirely behind the gateway.

## Services

- **Gateway (data plane):** OpenAI-compatible API, streaming and tool calls, on the hot path.
- **Control plane + admin UI:** teams, API keys, budgets, routing policies, prompt registry.
- **Async trace pipeline:** gateway → queue → trace store. Never blocks a request.
- **Eval runner:** background jobs that compare prompt versions and models.
- **Reference app:** a Tomato refund-resolution agent that only talks to LLMs through your gateway.

## Required contract

- `POST /api/eval/team` with optional `{"rpm", "budget_inr", "blocked_topics"}` creates a team with one key and returns `{"api_key"}`.
- `GET /api/eval/providers` returns `{"providers": ["<name>", ...]}`: the names the chaos header accepts.
- Any model name the gateway does not know (judges send `"model": "auto"`) routes by the team's policy.

## 1. Context

```mermaid
flowchart LR
  subgraph callers
    Teams[Product teams]
    Agent[Refund agent]
    Judges[Judge harness]
    AdminUser[Platform admin]
  end

  subgraph tomato[Tomato AI Platform]
    GW[Gateway<br/>data plane]
    CP[Control plane<br/>+ admin UI]
    TW[Trace worker]
    EV[Eval runner]
  end

  subgraph data
    PG[(Postgres + pgvector)]
    RD[(Redis)]
  end

  Caddy[Caddy :443<br/>only public listener]

  XAI[xAI API]
  Groq[Groq API]
  Sarvam[Sarvam API]
  OpenAI[OpenAI API]

  Teams -->|Bearer key| Caddy
  Agent -->|Bearer key, tools| Caddy
  Judges -->|chaos header and eval hooks| Caddy
  AdminUser --> Caddy
  Caddy -->|"/v1 and /healthz"| GW
  Caddy -->|"/api/eval, /admin, /dashboard"| CP

  GW --> XAI
  GW --> Groq
  GW --> Sarvam
  GW --> OpenAI
  GW <--> RD
  CP <--> PG
  CP -->|publish snapshots| RD
  GW -->|XADD trace| RD
  RD --> TW
  TW --> PG
  EV -->|completions as a team| GW
  EV --> PG
  CP --> EV
```

Callers never receive a vendor key. xAI, Groq, Sarvam, and OpenAI credentials stay in the gateway process environment. The refund agent is just another caller with its own team key.

Four boundaries matter:

| Boundary | What crosses it | What stays behind it |
| --- | --- | --- |
| Caller → gateway | OpenAI chat body, bearer key, optional chaos and prompt headers | Vendor keys, breaker state, raw PII |
| Gateway → vendor | Redacted chat body, vendor auth | Team keys, budgets, other teams' cache |
| Gateway → Redis stream | One redacted trace event | The client response; the stream is not awaited |
| Control plane → Redis | Team, key, policy, and active prompt snapshots | Eval history, dashboard aggregates |

## 2. Processes

One repository, one image, six commands. Processes share code in `shared/` and share nothing in memory. Horizontal scale is a second gateway replica, not a rewrite.

```mermaid
flowchart TB
  subgraph compose[docker compose]
    direction TB
    Caddy[Caddy :80 :443]
    GW1[gateway :8080]
    CP[control :8081]
    UI[admin UI<br/>served by control]
    WK[trace-worker]
    ER[eval-runner]
    AG[refund-agent :8090]
  end

  PG[(Postgres 16<br/>pgvector)]
  RD[(Redis 7)]

  Caddy --- GW1
  Caddy --- CP
  GW1 --- RD
  CP --- PG
  CP --- RD
  WK --- RD
  WK --- PG
  ER --- PG
  ER --- GW1
  AG --- GW1
  AG --- PG
  UI --- CP
```

| Process | Listens | Owns | Must not do |
| --- | --- | --- | --- |
| `gateway` | `:8080` | `/v1/chat/completions`, hot-path reads of Redis, provider proxy | Serve the admin UI, run eval jobs, insert traces into Postgres, execute the refund tools |
| `control` | `:8081` | Teams, keys, policies, prompts, eval-hook routes, dashboard queries, HTML admin | Sit on the chat hot path |
| `trace-worker` | none | Consume Redis stream `traces`, batch-insert Postgres, write cache rows after the response | Block the gateway, call vendors |
| `eval-runner` | none | Background comparison jobs | Bypass the gateway when it scores a prompt |
| `refund-agent` | `:8090` | Tool loop and the mock orders API it exposes to a human | Hold `XAI_API_KEY`, `GROQ_API_KEY`, `SARVAM_API_KEY`, or `OPENAI_API_KEY` |
| `admin` | via control | Pages for teams, keys, budgets, policies, prompt promote | Become a second source of truth |

Caddy is the only published listener. Every service uses `restart: unless-stopped`. Gateway and control stay on the Docker network. Public `GET /healthz` is the gateway check. Control's own `/healthz` and `/readyz` stay on that network: `/readyz` checks Redis for the gateway and Postgres for control.

### Repo map

```
gateway/        HTTP hot path, routing, breaker, guardrails, cache lookup
control/        CRUD, eval hooks, dashboard, admin pages
worker/         stream consumer, cache fill
eval_runner/    v1 vs v2 jobs
agent/          refund loop + mock orders
shared/         provider HTTP client, redaction, schemas, Redis keys
admin/          server-rendered pages, served by control
migrations/     Postgres
tests/          the judge script
deploy/Caddyfile
docker-compose.yml
```

## 3. Data stores

Postgres is the source of truth. Redis is the working set the gateway is allowed to touch on a warm request. pgvector rows are cache entries, written by the worker and read by the gateway.

```mermaid
erDiagram
  TEAM ||--o{ API_KEY : has
  TEAM ||--|| POLICY : uses
  TEAM ||--o{ PROMPT : owns
  PROMPT ||--o{ PROMPT_VERSION : versions
  TEAM ||--o{ EVAL_DATASET : owns
  EVAL_DATASET ||--o{ EVAL_CASE : contains
  EVAL_RUN ||--o{ EVAL_RESULT : produces
  PROMPT_VERSION ||--o{ EVAL_RUN : compared
  TEAM ||--o{ TRACE : billed
  API_KEY ||--o{ TRACE : attributed
  TEAM ||--o{ CACHE_ENTRY : isolated
  TEAM ||--o{ ORDER : "refund agent mock"

  TEAM {
    uuid id
    text name
    int rpm_default
    numeric budget_inr
    bigint budget_tokens
    text[] blocked_topics
    numeric cache_threshold
    int cache_ttl_seconds
  }
  API_KEY {
    uuid id
    uuid team_id
    text key_hash
    int rpm
    timestamptz revoked_at
  }
  POLICY {
    uuid team_id
    text mode
    text pinned_prompt
    text shadow_model
  }
  PROMPT_VERSION {
    uuid id
    uuid prompt_id
    int version
    text template
    text status
    jsonb response_schema
  }
  TRACE {
    uuid request_id
    uuid team_id
    text provider
    int prompt_tokens
    int completion_tokens
    numeric inr
    int latency_ms
    bool cache_hit
    text status
  }
  CACHE_ENTRY {
    uuid id
    uuid team_id
    vector embedding
    text user_text
    text answer
    int prompt_tokens
    int completion_tokens
    numeric inr
    timestamptz expires_at
  }
```

Redis key families:

| Key | Value | Written by | Read by |
| --- | --- | --- | --- |
| `apikey:<sha256>` | team id, rpm, policy, blocked topics, budget caps, active prompt | control, on create and on edit | gateway |
| `rpm:<key id>` | sorted set of request timestamps, 60 s sliding window | gateway | gateway |
| `budget:<team id>:inr` | remaining milli-rupees, no TTL | gateway reserve / reconcile | gateway |
| `budget:<team id>:tokens` | remaining tokens, no TTL | gateway | gateway |
| `inflight:<team id>` | sorted set, member `request_id`, score expiry unix ms | gateway | gateway |
| `inflight:<team id>:<request_id>` | reserved milli-rupees and tokens | gateway | gateway |
| `breaker:<provider>` | state, open-until, window counts | gateway | gateway |
| `breaker:<provider>:probe` | `SET NX` lock for the half-open trial | gateway | gateway |
| `latency:<provider>` | rolling p50 time-to-first-token | gateway | routing |
| stream `traces` | one JSON event, `MAXLEN ~ 100000` | gateway `XADD` | trace-worker |

A warm tool-bearing request, and any request whose redacted text contains a PII placeholder, does not query Postgres. A warm cache-eligible request adds one local embed and one indexed `team_id` nearest-neighbor query. That query is the only Postgres read on that path. The first request after a control-plane write may miss Redis, load the row once, and fill the key. Revoking a key deletes the Redis entry immediately so the next call is 401.

## 4. Hot path

The hot path is everything the client waits for. It ends when the gateway closes the HTTP response.

```mermaid
sequenceDiagram
  autonumber
  participant C as Client
  participant G as Gateway
  participant R as Redis
  participant V as pgvector
  participant P as Provider
  participant S as Redis stream

  C->>G: POST /v1/chat/completions
  G->>R: HGETALL apikey
  alt key missing in Redis
    G->>G: one Postgres read, then fill Redis
  end
  G->>G: redact PII, check blocked topics
  G->>R: drop expired holds, RPM check, budget reserve
  alt over rpm or budget
    G-->>C: 429
  end
  alt tools, or a PII placeholder in the redacted text
    G->>G: skip embedder and pgvector
  else cache-eligible
    G->>V: nearest cache rows for this team
  end
  alt safe hit
    G->>R: reconcile reserve to stored provider usage
    G-->>C: replay completion or SSE
    G->>S: XADD cache_hit trace (5 ms)
  else miss
    G->>G: choose provider, then a model id that provider lists
    alt chaos header names this provider
      G->>G: synthetic failure, request scoped
    else call
      G->>P: chat completions, stream, include_usage
      P-->>G: tokens + usage
    end
    alt failed before first client token
      G->>P: retry, then next provider with its own model id
    end
    G->>R: reconcile reserve to provider usage
    G-->>C: SSE or JSON, then close
    G->>S: XADD redacted trace (5 ms)
  end
```

Steps that look like I/O and are still on the path: Redis, and the provider socket. A cache-eligible request also waits on the local embedding and one pgvector query. Tool turns and redacted texts skip both. Steps that are off the path: the trace insert, the cache write, eval jobs, shadow scoring, and every admin page.

The `XADD` has a 5 ms budget. If Redis is slow, the gateway increments `trace_enqueue_dropped` and still returns the completion. A stopped worker grows the stream until `MAXLEN` trims it. The client does not feel that.

```mermaid
flowchart LR
  subgraph onpath[Hot path — client is waiting]
    A[Auth] --> B[Guardrails]
    B --> C[RPM and budget reserve]
    C --> D[Cache lookup]
    D --> E[Route and provider proxy]
    E --> F[Reconcile usage]
    F --> G[Close response]
  end
  subgraph offpath[After the response]
    H[Trace insert]
    I[Cache fill]
    J[Shadow compare]
    K[Dashboard]
  end
  G -.-> H
  G -.-> I
```

The load test on 26 December sends 50 concurrent streams that each include a dummy tool definition, so the gateway skips the embedder and pgvector. Overhead is `client_ttfb - mock_handler_time`, and the target is p95 under 50 ms. A second published number is the p95 of one cache-eligible lookup, the local embed plus the indexed `team_id` query, with no 50 ms claim on that line. FastEmbed is loaded at gateway startup from weights baked into the image. The outbound `max_tokens` is the reserved output cap. Every streaming vendor call sends `stream_options: {"include_usage": true}`.

## 5. Routing, retries, circuit breaker

A team policy is `cheapest`, `fastest`, or `best_quality`. An unknown `model`, including `"auto"`, follows that policy. A known model id chooses the provider that lists it and is sent only to that provider. Fallback walks the rest of the policy order. Each hop sends the requested id when that provider lists it, and otherwise sends that provider's default for the team policy.

| Policy | Primary | Then |
| --- | --- | --- |
| `cheapest` | Lowest ₹ per 1K output tokens, then input price | The rest of that price order, each with its own model id |
| `fastest` | Lowest rolling p50 time-to-first-token. Cold start seeds Groq first. | The rest of that order, each with its own model id |
| `best_quality` | Highest eval rank. xAI until the first eval run writes a rank. | The rest of that order, each with its own model id |

```mermaid
flowchart TD
  Start[Pick ordered provider list] --> Next{Provider left?}
  Next -->|no| Fail[503 all providers failed]
  Next -->|yes| Chaos{Chaos header names it?}
  Chaos -->|yes| Skip[Synthetic failure<br/>do not touch breaker]
  Chaos -->|no| Open{Breaker open?}
  Open -->|yes| Skip2[Skip provider]
  Open -->|no| Call[Call with a model id this provider lists]
  Call --> Ok{2xx and first token?}
  Ok -->|success| Done[Stream to client]
  Ok -->|429, 5xx, timeout, connect error<br/>and no client token yet| Retry{Retries left?}
  Retry -->|yes| Back[Backoff 200 ms then 800 ms] --> Call
  Retry -->|no| Count[Count breaker failure] --> Next
  Skip --> Next
  Skip2 --> Next
```

Retries stay on the same provider, at most two, and only before any token has been written to the client. Backoff is 200 ms then 800 ms plus jitter. A `Retry-After` shorter than the remaining deadline wins. A 400 whose body says the model does not exist retries once with that provider's policy default, then counts as a failure for this request and moves on. Other 4xx responses are final for that provider and do not count as breaker failures, because they are request bugs (except 429, which does count).

Once the client has received a token, the gateway finishes that stream or emits an error event. It does not start a second provider under a half-written answer.

### Breaker state

One breaker per provider, shared by every gateway replica through Redis.

```mermaid
stateDiagram-v2
  [*] --> closed
  closed --> open: at least 5 outcomes in 30s\nand failure rate at least 50%
  open --> half_open: open-until elapsed
  half_open --> closed: probe success\nwindow cleared
  half_open --> open: probe failure\nopen duration doubles\ncap 5 min
```

- Failures that count: provider 429, 5xx, timeout, connection error.
- Chaos does not count and does not take the probe lock. `X-Tomato-Chaos: fail-provider=xai` fails xAI for this request only. The next provider in the policy answers with a model id it lists. On the cold-start fastest seed that provider is Groq. The next request, with no header, still sees a closed xAI breaker. A model id pinned to the failed provider is not forwarded.
- While `open`, every replica skips that provider.
- The half-open probe is a `SET NX` so two replicas cannot both probe.
- Open duration starts at 30 s and doubles up to 5 min.
- Probe success deletes the window counters and sets `closed`.

## 6. Budgets and rate limits

RPM is per key, a Redis sorted set of timestamps in a 60 s sliding window. The eval hook's `rpm` is the cap for the key it just created.

Money and tokens are per team. `budget_inr` from `POST /api/eval/team` is the remaining cap the judges will exhaust, and it does not refill. A team created from the admin UI refills to its configured cap when a reserve finds `window_start` older than 24 h. That refill runs inside the reserve script. The balance keys have no TTL.

```mermaid
sequenceDiagram
  participant G as Gateway
  participant R as Redis
  participant P as Provider

  G->>G: estimate input tokens locally<br/>output cap = max_tokens or 512
  G->>R: drop expired inflight members
  G->>R: reserve if balance minus unexpired holds fits
  alt reserve does not fit
    G-->>G: 429 budget_exceeded, no vendor call
  else reserved
    G->>P: completion, max_tokens = reserved output cap<br/>stream_options.include_usage
    P-->>G: usage.prompt_tokens, usage.completion_tokens
    G->>R: delete hold, debit actual tokens and ₹
  end
```

Each hold is a member of `inflight:<team>`, scored by expiry, which is the request deadline plus 30 s. The hash `inflight:<team>:<request_id>` stores the reserved milli-rupees and tokens. Available balance is `balance - sum(unexpired holds)`. A crashed gateway releases the hold when that score passes, on the next reserve.

₹ uses a price table on the provider config, INR per 1K input tokens and per 1K output tokens. Sarvam's published ₹ per 1M is divided by 1000. OpenAI's USD per 1M is multiplied by `USD_INR` and then divided by 1000. The debit prefers the provider's usage object from the final stream chunk. If that chunk is missing, the gateway debits its local count and marks the trace `usage_source=estimated`. A cache hit reserves the usage stored on the cache row and reconciles to those figures.

429 bodies use the OpenAI error envelope. RPM sets `type` to `rate_limit_exceeded` and sends `Retry-After`. Budget sets `type` to `budget_exceeded`.

Concurrent requests cannot overspend: the reserve is one Redis script. Two in-flight calls each hold their own estimate until reconcile or expiry.

## 7. Guardrails

Redaction runs in the gateway before cache lookup and before any vendor byte is sent. The gateway replacement is one-way. Logs, traces, and cache text store the redacted form. The same function runs on the outbound vendor body, on tool results, and on the trace payload.

The scan is one pass. It keeps non-overlapping spans in this order: email, then PAN, then Aadhaar, then phone. Aadhaar is matched before the phone pattern, so a 12-digit number written in groups is stored as `[AADHAAR]`. A second pass is stable, because the placeholders match none of the four patterns. Numbered agent tokens such as `[PHONE_1]` also match none of them, so the gateway leaves those tokens in place.

```mermaid
flowchart TD
  In[Messages] --> Redact[One pass: email, PAN,<br/>Aadhaar, then phone]
  Redact --> Topic{Blocked topic<br/>in user or system text?}
  Topic -->|yes| Deny[400 policy_violation]
  Topic -->|no| Cache[Cache lookup on redacted text]
  Cache --> Vendor[Vendor sees placeholders only]
  Vendor --> Schema{response_format<br/>is JSON schema?}
  Schema -->|no| Out[Return to client]
  Schema -->|yes| Valid{Valid?}
  Valid -->|yes| Out
  Valid -->|no| Repair[One repair call with<br/>schema + validator errors]
  Repair --> Out2[Return repaired body,<br/>or the original plus an error field]
```

| Priority | Class | Match | Stored as |
| --- | --- | --- | --- |
| 1 | Email | mailbox | `[EMAIL]` |
| 2 | PAN | `[A-Z]{5}[0-9]{4}[A-Z]` | `[PAN]` |
| 3 | Aadhaar | 12 digits, first digit 2–9, optional single spaces or hyphens | `[AADHAAR]` |
| 4 | Phone | Indian mobile, optional `+91` or leading `0`, 10 digits starting 6–9 | `[PHONE]` |

Blocked topics are the team's list, matched case-insensitively as substrings. A hit does not call a vendor and does not write the cache.

Schema repair applies when `response_format` carries a JSON schema. The gateway buffers the provider output, validates, and on failure makes one more call whose user message includes the schema and the validator errors. The repair call goes through the same redaction. Streaming clients receive a single clean SSE sequence after that buffer, so they never see the broken JSON. A repair that is still invalid returns the original body plus an error field and keeps the trace.

## 8. Semantic cache

The cache is allowed to save money only when it cannot change the answer a careful caller would accept.

An entry is eligible only when temperature is 0 or omitted, the request has no tools, the redacted text contains no `[PHONE]`, `[EMAIL]`, `[AADHAAR]`, `[PAN]`, or numbered agent token, the completion is finished assistant text, and the team has caching on. Default TTL is 10 minutes. Default cosine threshold is 0.97. A request that fails any of those checks is a miss: it does not call the embedder and it does not query pgvector.

```mermaid
flowchart TD
  Q[Redacted request] --> Elig{Eligible?}
  Elig -->|no| Miss[Miss, skip pgvector]
  Elig -->|yes| Emb[Local embedding]
  Emb --> NN[pgvector top 2<br/>WHERE team_id = this team<br/>AND exact metadata]
  NN --> Thr{Top1 similarity ≥ 0.97<br/>and Jaccard ≥ 0.98?}
  Thr -->|no| Miss
  Thr -->|yes| Clash{Top2 also ≥ 0.97<br/>and answer text differs?}
  Clash -->|yes| Miss
  Clash -->|no| Hit[Replay stored completion]
```

Exact metadata, all of it, before similarity is considered:

- `team_id`
- pinned model or policy id
- system prompt hash, or prompt version id
- response schema hash

Tool turns are not stored, so a tool-schema hash never has to match a live call. Text that contains a PII placeholder is not stored. Similarity never overrides a metadata mismatch. Two teams with the same question do not share rows, because every query is filtered by `team_id`.

A row is served only when the top hit clears 0.97 and the token-set Jaccard of the redacted user text against the stored user text clears 0.98. An order id, amount, or name change fails the Jaccard check even when the embeddings are close. If the second neighbor also clears 0.97 and its answer text differs, the lookup is a miss.

The cache row stores `prompt_tokens`, `completion_tokens`, and `inr` from the provider call that produced it. A hit reserves that stored cost, replays the completion as a normal JSON body or as SSE, reconciles the hold to those figures, and sets `cache_hit=true`. The worker writes new entries after the response. A failed cache write does not fail the caller. Hit rate on the dashboard is hits / (hits + misses) per team.

## 9. Trace pipeline

```mermaid
flowchart LR
  GW[Gateway] -->|XADD maxlen 100000<br/>5 ms budget| ST[[Redis stream traces]]
  ST -->|XREADGROUP batch| WK[trace-worker]
  WK --> PG[(traces table)]
  WK --> VEC[(cache_entry)]
  PG --> Dash[Dashboard SQL<br/>p50, p95, error rate,<br/>spend by team]
```

One event carries `request_id`, `team_id`, `key_id`, `requested_model`, `outbound_model`, policy, provider, `fallback_from`, prompt and completion tokens, ₹, `usage_source`, latency, time to first token, cache hit, PII redaction count, `breaker_bypassed`, status, error type, and the redacted messages.

The worker acknowledges a batch only after the insert commits. A crash redelivers the pending entries. The dashboard reads Postgres through the control plane. It never tails the stream itself.

Spend by team is `sum(inr)` grouped by `team_id` over the window the page asks for. p50 and p95 are `percentile_cont` on `latency_ms` for completed requests. Error rate is the share of rows whose status is not success.

## 10. Prompt registry and evals

```mermaid
flowchart TB
  Author[Admin or API] -->|insert draft| PV[prompt_versions]
  Author -->|promote| Act[status = active<br/>previous active → draft]
  Act --> RD[(Redis snapshot)]
  GW[Gateway] -->|X-Tomato-Prompt: name@active| RD

  ER[eval-runner] -->|for each case, v1 and v2,<br/>model A and model B| GW
  ER --> Res[eval_results]
  Res --> Rank[updates best_quality rank]
```

A version stores a template with `{{variables}}`, a status (`draft` or `active`), and an optional response schema. Promote flips the active row in Postgres and refreshes Redis. No process restart. The next gateway call that sends `X-Tomato-Prompt: refund@active` renders the new template.

The eval runner is a background worker. A run names a dataset, version A, version B, and two model ids. The runner uses its own team, seeded with a high `budget_inr` and a high token cap. Judge teams created by `POST /api/eval/team` are never reused for these runs. Every completion goes through the gateway with the eval team's key, so guardrails, budgets, and traces apply. Each model id is sent only if a provider lists it; otherwise the runner sends `auto`. Accuracy is exact match on `expected`. Latency and ₹ come from the gateway response and the trace. The comparison stored for the demo is accuracy, mean latency, and total ₹, per version, per model.

`POST /api/eval/team` is not this system. It is the judge hook that mints a team and one key. It exists only when `TOMATO_EVAL_HOOKS=1`.

## 11. Refund agent

```mermaid
sequenceDiagram
  participant U as Operator
  participant A as Refund agent
  participant DB as Mock orders
  participant G as Gateway
  participant P as Provider

  U->>A: Refund order 1001, phone ...
  A->>A: replace spans with [PHONE_1], keep the map in memory
  A->>G: chat with tools, tokens only
  G->>P: tokenized transcript
  P-->>G: tool_call search_orders [PHONE_1]
  G-->>A: tool_call
  A->>A: substitute the raw phone from the map
  A->>DB: search_orders raw phone
  DB-->>A: row
  A->>G: tool result with order_id, status, amount_inr, refundable
  G->>P: masked tool result
  P-->>G: final answer
  G-->>A: assistant message
  A-->>U: decision
```

The agent owns the tool implementations: `get_order`, `search_orders`, `issue_refund`, `get_refund_policy`. The gateway only forwards `tools` and `tool_calls`. Orders live in Postgres (`id`, `customer_name`, `phone`, `email`, `amount_inr`, `status`, `refundable`) and are seeded with a known refundable row `1001`.

The operator talks to the agent, so the agent sees the raw phone before the gateway does. For each request it copies the user message, replaces each sensitive span with a numbered token (`[PHONE_1]`, `[EMAIL_1]`), and keeps `{token → raw}` in memory for that request only. When the model calls `search_orders` with `[PHONE_1]`, the agent substitutes the raw phone and queries the mock table. The tool result that goes back through the gateway carries `order_id`, `status`, `amount_inr`, and `refundable`. The map is never written to logs, Redis, Postgres, or the trace. The vendor body and the trace keep `[PHONE_1]`. The gateway remains the one-way backstop for any span the agent left raw. The agent's process environment has a Tomato team key and no vendor key. Its calls show up on the dashboard under that team.

## 12. Control plane and the admin UI

The control plane is the only writer of team configuration.

```mermaid
flowchart LR
  UI[Admin pages] --> API[Control API]
  Hook[POST /api/eval/team] --> API
  API --> PG[(Postgres)]
  API -->|write-through| RD[(Redis snapshots)]
  GW[Gateway replicas] -->|read| RD
```

Writes that must be visible on the next request: create team, create or revoke key, change rpm, change budget, change policy, change blocked topics, promote a prompt. Each of those updates Postgres and the Redis snapshot in the same handler. A Redis miss still falls back to Postgres once, then refills the snapshot.

The admin UI is server-rendered by `control`. Pages cover teams, keys, budgets, policies, blocked topics, and prompt promotion. The UI posts to the same handlers the API uses. It does not write to Redis on its own.

Judge hooks, enabled only with `TOMATO_EVAL_HOOKS=1`:

```
POST /api/eval/team
body, all optional: rpm, budget_inr, blocked_topics
response: {"api_key": "tomato_..."}

GET /api/eval/providers
response: {"providers": ["xai", "groq", "sarvam", "openai"]}
```

The strings in `providers` are the only legal values for `X-Tomato-Chaos: fail-provider=<name>`.

## 13. External providers

All four vendors speak the OpenAI chat API, so the gateway has one HTTP client parameterized by name, base URL, key, timeout, and model list. Sarvam also accepts `api-subscription-key`; the gateway sends `Authorization: Bearer` on every vendor call.

| Chaos name | Base URL | Credential | Role in default policy |
| --- | --- | --- | --- |
| `xai` | `https://api.x.ai/v1` | `XAI_API_KEY` | `best_quality` primary until evals say otherwise |
| `groq` | `https://api.groq.com/openai/v1` | `GROQ_API_KEY` | `fastest` cold-start primary |
| `sarvam` | `https://api.sarvam.ai/v2` | `SARVAM_API_KEY` | Next in the policy order after xAI and Groq |
| `openai` | `https://api.openai.com/v1` | `OPENAI_API_KEY` | Last in the cold-start order |

A model id the config knows is pinned to the provider that lists it. Anything else, including `auto`, is the team policy. Fallback walks the remaining providers and sends each one its own default for that policy.

xAI and Groq model ids are copied from their docs when the gateway is implemented. Sarvam and OpenAI use the chat ids below, taken from their docs on 25 December 2026. Speech, embedding, image, and decision-only ids are not in the gateway catalog. Sarvam prices are ₹ per 1M tokens. OpenAI prices are USD per 1M tokens; the gateway converts them with `USD_INR` from the environment into ₹ per 1K.

| Provider | Model id | Default for | Input / output per 1M |
| --- | --- | --- | --- |
| `sarvam` | `sarvam-105b` | `cheapest`, `best_quality` | ₹10 / ₹25 |
| `sarvam` | `sarvam-105b-conversations` | | ₹10 / ₹25 |
| `sarvam` | `glm5.3-flash` | | ₹13.5 / ₹45 |
| `sarvam` | `gemma4` | | ₹35 / ₹90 |
| `sarvam` | `deepseekv4.1-flash-1214` | | ₹14 / ₹55 |
| `sarvam` | `deepseekv4.1-flash-1017` | | ₹14 / ₹55 |
| `sarvam` | `deepseekv4.1-flash-1017-interactive` | `fastest` | same checkpoint, high-throughput deploy |
| `sarvam` | `glm5.3` | | ₹126 / ₹390 |
| `sarvam` | `qwen38-27b` | | ₹18 / ₹230 |
| `openai` | `gpt-6-luna` | `cheapest` | $0.10 / $0.50 |
| `openai` | `gpt-6.1-terra` | `fastest` | $1 / $5 |
| `openai` | `gpt-6.2-sol` | | $2 / $10 |
| `openai` | `gpt-6.3-astra` | `best_quality` | $8 / $40 |

`deepseekv4-pro` and `kimi-k3.1-pro` are Sarvam provisioned-throughput models and are left out. A key without that entitlement is rejected.

Another provider is a new config row plus a name in `GET /api/eval/providers`. The routing and breaker code stays the same.

Shadow traffic (phase 10) adds `shadow_model` on the policy. After the client response is closed, the gateway sends a copy to that model and the worker stores latency and ₹ beside the primary. The client never sees the shadow body.

## 14. Deployment

```mermaid
flowchart TB
  subgraph vm[Single VM]
    C[docker compose<br/>restart unless-stopped]
    C --> Edge[Caddy :443]
    C --> PG[(pgvector postgres)]
    C --> RD[(redis)]
    C --> GW[gateway]
    C --> CP[control + admin]
    C --> WK[trace-worker]
    C --> ER[eval-runner]
    C --> AG[refund-agent]
    Edge --> GW
    Edge --> CP
  end
  GW --> Internet[xAI, Groq, Sarvam, OpenAI]
```

Caddy is the only public listener. `/v1/*` and `/healthz` go to the gateway. `/api/eval/*`, `/admin`, and `/dashboard` go to the control plane. `.env` supplies `DATABASE_URL`, `REDIS_URL`, `XAI_API_KEY`, `GROQ_API_KEY`, `SARVAM_API_KEY`, `OPENAI_API_KEY`, `USD_INR`, `TOMATO_EVAL_HOOKS`, and `PUBLIC_ORIGIN`. The load test on 26 December adds a compose profile that points the gateway at an in-network mock provider so vendor time can be subtracted. Tool-bearing streams are the overhead measurement. Cache-eligible lookups are reported on a separate line.

Gateway replicas, if the overhead test needs them, share Redis and have no sticky session. SSE connections are long-lived and stick to the replica that accepted them; the next request may land anywhere.

## 15. What fails at 10×

```mermaid
flowchart TD
  Load[10× tool and agent streams] --> Q{Vendor quota}
  Q -->|429s| BR[Breaker opens<br/>traffic moves to the next provider]
  BR --> Q2{That provider quota}
  Q2 -->|429s| Client429[Callers get fallback errors<br/>or their own RPM 429]
  Q -->|vendors hold| CPU[One gateway process<br/>saturates on SSE fan-out]
  CPU --> Stream[Redis stream grows<br/>MAXLEN trims old traces]
  Cache[10× cache-eligible traffic] --> Emb[Local embedder saturates<br/>before Postgres]
```

On tool and agent traffic, vendor quota breaks first. That traffic never touches Postgres. The breaker shifts it onto the next provider in the policy, which 429s next. After that, one gateway process saturates on SSE fan-out, and the trace stream lags until `MAXLEN` trims it. Cache-eligible traffic is the exception: each request pays one local embed and one indexed `team_id` query, and at 10× of that traffic the embedder saturates before Postgres.

The lever is more gateway replicas, each with the local model already loaded, plus a cheaper primary in the team policy. Callers see 429s from RPM and budgets rather than an unbounded in-memory queue.

## 16. Security and privacy

- Team keys are stored as hashes. The plaintext is returned once, from create-key or from the eval hook.
- Vendor keys are environment variables on the gateway only.
- PII replacement happens before the cache key is embedded, before the vendor request is built, and before the trace event is serialized. The refund agent's `{token → raw}` map stays in that request's memory and is never written to logs, Redis, Postgres, or the trace.
- Eval hooks that mint keys stay off unless `TOMATO_EVAL_HOOKS=1`.
- Cache rows, traces, and logs for one team are queried with that team's id. There is no admin cache view that omits the filter.

## 17. How this maps to the brief

| Brief piece | Where it lives |
| --- | --- |
| Gateway, streaming, tools | `gateway`, section 4 |
| Control plane, keys, budgets, policies, prompts | `control`, sections 3, 6, 10, 12 |
| Async trace pipeline | Redis stream + `trace-worker`, section 9 |
| Eval runner | `eval-runner`, section 10 |
| Refund agent on a mock orders database | `refund-agent`, section 11 |
| Chaos header | section 5, request-scoped, breaker untouched |
| `model: auto` | section 5, team policy |
| Semantic cache | section 8, pgvector, per team |
| Dashboard p50, p95, errors, spend | section 9 |
