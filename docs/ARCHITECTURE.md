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

  XAI[xAI API]
  Groq[Groq API]
  Sarvam[Sarvam API]
  OpenAI[OpenAI API]

  Teams -->|Bearer key<br/>POST /v1/chat/completions| GW
  Agent -->|Bearer key, tools| GW
  Judges -->|chaos header + eval hooks| GW
  Judges -->|POST /api/eval/team| CP
  AdminUser --> CP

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
    GW1[gateway :8080]
    CP[control :8081]
    UI[admin UI<br/>served by control]
    WK[trace-worker]
    ER[eval-runner]
    AG[refund-agent :8090]
  end

  PG[(Postgres 16<br/>pgvector)]
  RD[(Redis 7)]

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

`GET /healthz` on gateway and control checks process liveness. `GET /readyz` also checks Redis (gateway) or Postgres (control).

### Repo map

```
gateway/        HTTP hot path, routing, breaker, guardrails, cache lookup
control/        CRUD, eval hooks, dashboard, admin pages
worker/         stream consumer, cache fill
eval_runner/    v1 vs v2 jobs
agent/          refund loop + mock orders
shared/         provider HTTP client, redaction, schemas, Redis keys
migrations/     Postgres
tests/          the judge script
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
    text answer
    timestamptz expires_at
  }
```

Redis key families:

| Key | Value | Written by | Read by |
| --- | --- | --- | --- |
| `apikey:<sha256>` | team id, rpm, policy, blocked topics, budget caps, active prompt | control, on create and on edit | gateway |
| `rpm:<key id>:<minute>` | counter, TTL 120 s | gateway | gateway |
| `budget:<team id>:inr` | remaining milli-rupees | gateway reserve / reconcile | gateway |
| `budget:<team id>:tokens` | remaining tokens | gateway | gateway |
| `breaker:<provider>` | state, open-until, window counts | gateway | gateway |
| `breaker:<provider>:probe` | `SET NX` lock for the half-open trial | gateway | gateway |
| `latency:<provider>` | rolling p50 time-to-first-token | gateway | routing |
| stream `traces` | one JSON event, `MAXLEN ~ 100000` | gateway `XADD` | trace-worker |

A warm chat request does not query Postgres. The first request after a control-plane write may miss Redis, load the row once, and fill the key. Revoking a key deletes the Redis entry immediately so the next call is 401.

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
  G->>R: RPM incr + budget reserve
  alt over rpm or budget
    G-->>C: 429
  end
  G->>V: nearest cache rows for this team
  alt safe hit
    G->>R: reconcile reserve to cached usage
    G-->>C: replay completion or SSE
    G->>S: XADD cache_hit trace (5 ms)
  else miss
    G->>G: choose provider from policy and breaker
    alt chaos header names this provider
      G->>G: synthetic failure, request scoped
    else call
      G->>P: chat completions, stream
      P-->>G: tokens + usage
    end
    alt failed before first client token
      G->>P: retry, then fallback provider
    end
    G->>R: reconcile reserve to provider usage
    G-->>C: SSE or JSON, then close
    G->>S: XADD redacted trace (5 ms)
  end
```

Steps that look like I/O and are still on the path: Redis, the local embedding, the pgvector nearest-neighbor query, and the provider socket. Steps that are off the path: the trace insert, the cache write, eval jobs, shadow scoring, and every admin page.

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

Gateway overhead for the load test is client time minus provider time. The mock provider used on 26 December records its own handler time so the subtraction is honest. Embedding time is counted in overhead because the model runs in-process. That is why the cache threshold check is a single indexed query filtered by `team_id`, and why tool turns skip the embedding entirely.

## 5. Routing, retries, circuit breaker

A team policy is `cheapest`, `fastest`, or `best_quality`. An unknown `model`, including `"auto"`, follows that policy. A known model id pins the model and still falls back along the rest of the policy order.

| Policy | Primary | Then |
| --- | --- | --- |
| `cheapest` | Lowest ₹ per 1K output tokens, then input price | The other provider |
| `fastest` | Lowest rolling p50 time-to-first-token | The other provider. Cold start seeds Groq first. |
| `best_quality` | Highest eval rank. xAI until the first eval run writes a rank. | The other provider |

```mermaid
flowchart TD
  Start[Pick ordered provider list] --> Next{Provider left?}
  Next -->|no| Fail[503 all providers failed]
  Next -->|yes| Chaos{Chaos header names it?}
  Chaos -->|yes| Skip[Synthetic failure<br/>do not touch breaker]
  Chaos -->|no| Open{Breaker open?}
  Open -->|yes| Skip2[Skip provider]
  Open -->|no| Call[Call with timeout]
  Call --> Ok{2xx and first token?}
  Ok -->|success| Done[Stream to client]
  Ok -->|429, 5xx, timeout, connect error<br/>and no client token yet| Retry{Retries left?}
  Retry -->|yes| Back[Backoff 200 ms then 800 ms] --> Call
  Retry -->|no| Count[Count breaker failure] --> Next
  Skip --> Next
  Skip2 --> Next
```

Retries stay on the same provider, at most two, and only before any token has been written to the client. Backoff is 200 ms then 800 ms plus jitter. A `Retry-After` shorter than the remaining deadline wins. Other 4xx responses are final for that provider and do not count as breaker failures, because they are request bugs (except 429, which does count).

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
- Chaos does not count and does not take the probe lock. `X-Tomato-Chaos: fail-provider=xai` fails xAI for this request only, then Groq answers. The next request, with no header, still sees a closed xAI breaker.
- While `open`, every replica skips that provider.
- The half-open probe is a `SET NX` so two replicas cannot both probe.
- Open duration starts at 30 s and doubles up to 5 min.
- Probe success deletes the window counters and sets `closed`.

## 6. Budgets and rate limits

RPM is per key, a Redis sliding window of 60 s. The eval hook's `rpm` is the cap for the key it just created.

Money and tokens are per team. `budget_inr` from `POST /api/eval/team` is the remaining cap the judges will exhaust. A team created from the admin UI gets a rolling 24 h cap.

```mermaid
sequenceDiagram
  participant G as Gateway
  participant R as Redis
  participant P as Provider

  G->>G: estimate input tokens locally<br/>output cap = max_tokens or 512
  G->>R: reserve ₹ and tokens if remaining allows
  alt reserve does not fit
    G-->>G: 429 budget_exceeded, no vendor call
  else reserved
    G->>P: completion
    P-->>G: usage.prompt_tokens, usage.completion_tokens
    G->>R: release reserve, debit actual tokens and ₹
  end
```

₹ uses a price table on the provider config, INR per 1K input tokens and per 1K output tokens. The debit prefers the provider's usage object. If a stream omits usage, the gateway debits its local count and marks the trace `usage_source=estimated`.

429 bodies use the OpenAI error envelope. RPM sets `type` to `rate_limit_exceeded` and sends `Retry-After`. Budget sets `type` to `budget_exceeded`.

Concurrent requests cannot overspend: the reserve is atomic in Redis (`EVAL` script or `DECRBY` with a floor check). Two in-flight calls each hold their own estimate until reconcile.

## 7. Guardrails

Redaction runs in the gateway before cache lookup and before any vendor byte is sent. Logs, traces, and cache text store the redacted form.

```mermaid
flowchart TD
  In[Messages] --> Redact[Replace phone, email,<br/>Aadhaar, PAN]
  Redact --> Topic{Blocked topic<br/>in user or system text?}
  Topic -->|yes| Deny[400 policy_violation]
  Topic -->|no| Cache[Cache lookup on redacted text]
  Cache --> Vendor[Vendor sees placeholders only]
  Vendor --> Schema{response_format<br/>is JSON schema?}
  Schema -->|no| Out[Return to client]
  Schema -->|yes| Valid{Valid?}
  Valid -->|yes| Out
  Valid -->|no| Repair[One repair call with<br/>schema + validator errors]
  Repair --> Out2[Return repaired body<br/>or error if still invalid]
```

| Class | Match | Stored as |
| --- | --- | --- |
| Phone | Indian mobile, optional `+91` or leading `0`, optional spaces | `[PHONE]` |
| Email | mailbox | `[EMAIL]` |
| Aadhaar | 12 digits, first digit 2–9, optional spaces or hyphens | `[AADHAAR]` |
| PAN | five letters, four digits, one letter | `[PAN]` |

Blocked topics are the team's list, matched case-insensitively as substrings. A hit does not call a vendor and does not write the cache.

Schema repair applies when `response_format` carries a JSON schema. The gateway buffers the provider output, validates, and on failure makes one more call whose user message includes the schema and the validator errors. Streaming clients receive a single clean SSE sequence after that buffer, so they never see the broken JSON. A repair that is still invalid returns an error and keeps the trace.

## 8. Semantic cache

The cache is allowed to save money only when it cannot change the answer a careful caller would accept.

An entry is eligible only when temperature is 0 or omitted, the request has no tools, the completion is finished assistant text, and the team has caching on. Default TTL is 10 minutes. Default cosine threshold is 0.97.

```mermaid
flowchart TD
  Q[Redacted request] --> Elig{Eligible?}
  Elig -->|no| Miss[Miss, call provider]
  Elig -->|yes| Emb[Local embedding]
  Emb --> NN[pgvector top 2<br/>WHERE team_id = this team<br/>AND exact metadata]
  NN --> Thr{Top1 similarity ≥ 0.97?}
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

Tool turns are not stored, so a tool-schema hash never has to match a live call. Similarity never overrides a metadata mismatch. Two teams with the same question do not share rows, because every query is filtered by `team_id`.

The wrong-answer brake is the second neighbor. If two stored answers both clear 0.97 and disagree, the gateway treats the lookup as a miss and calls a provider. That is the case the walkthrough will ask about.

Hits are replayed as a normal JSON body or as SSE chunks, and the trace sets `cache_hit=true`. The worker writes new entries after the response. A failed cache write does not fail the caller. Hit rate on the dashboard is hits / (hits + misses) per team.

## 9. Trace pipeline

```mermaid
flowchart LR
  GW[Gateway] -->|XADD maxlen 100000<br/>5 ms budget| ST[[Redis stream traces]]
  ST -->|XREADGROUP batch| WK[trace-worker]
  WK --> PG[(traces table)]
  WK --> VEC[(cache_entry)]
  PG --> Dash[Dashboard SQL<br/>p50, p95, error rate,<br/>spend by team]
```

One event carries `request_id`, `team_id`, `key_id`, requested model, policy, provider, `fallback_from`, prompt and completion tokens, ₹, latency, time to first token, cache hit, PII redaction count, status, error type, and the redacted messages.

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

The eval runner is a background worker. A run names a dataset, version A, version B, and two model ids. Every completion goes through the gateway with the eval team's key, so guardrails, budgets, and traces apply. Accuracy is exact match on `expected`. Latency and ₹ come from the gateway response and the trace. The comparison stored for the demo is accuracy, mean latency, and total ₹, per version, per model.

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
  A->>G: chat with tools
  G->>P: redacted transcript
  P-->>G: tool_call get_order
  G-->>A: tool_call
  A->>DB: get_order 1001
  DB-->>A: row
  A->>G: tool result
  G->>P: redacted tool result
  P-->>G: final answer
  G-->>A: assistant message
  A-->>U: decision
```

The agent owns the tool implementations: `get_order`, `search_orders`, `issue_refund`, `get_refund_policy`. The gateway only forwards `tools` and `tool_calls`. Orders live in Postgres (`id`, `customer_name`, `phone`, `email`, `amount_inr`, `status`, `refundable`) and are seeded with a known refundable row `1001`.

The phone number the operator typed is used by the agent to query the mock database locally. The transcript that crosses the gateway is redacted first, so the vendor and the trace see `[PHONE]`. The agent's process environment has a Tomato team key and no vendor key. Its calls show up on the dashboard under that team.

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
  subgraph vm[Single VM or laptop]
    C[docker compose]
    C --> PG[(pgvector postgres)]
    C --> RD[(redis)]
    C --> GW[gateway]
    C --> CP[control + admin]
    C --> WK[trace-worker]
    C --> ER[eval-runner]
    C --> AG[refund-agent]
  end
  GW --> Internet[xAI, Groq, Sarvam, OpenAI]
```

`.env` supplies `DATABASE_URL`, `REDIS_URL`, `XAI_API_KEY`, `GROQ_API_KEY`, `SARVAM_API_KEY`, `OPENAI_API_KEY`, `USD_INR`, and `TOMATO_EVAL_HOOKS`. The load test on 26 December adds a compose profile that points the gateway at an in-network mock provider so vendor time can be subtracted.

Gateway replicas, if the overhead test needs them, share Redis and have no sticky session. SSE connections are long-lived and stick to the replica that accepted them; the next request may land anywhere.

## 15. What fails at 10×

```mermaid
flowchart TD
  Load[10× concurrent streams] --> Q{Vendor quota}
  Q -->|429s| BR[Breaker opens<br/>traffic moves to the other vendor]
  BR --> Q2{Second vendor quota}
  Q2 -->|429s| Client429[Callers get fallback errors<br/>or their own RPM 429]
  Q -->|vendors hold| CPU[One gateway process<br/>saturates on SSE fan-out]
  CPU --> Stream[Redis stream grows<br/>MAXLEN trims old traces]
  Stream --> OK[In-flight requests still complete<br/>Postgres is not on the path]
```

Provider quotas break first. The gateway does not read Postgres on a warm request, so the database is not the first limit. After both vendors are shedding 429s, a single gateway process runs out of CPU proxying streams. The trace stream lags and then trims. Callers see rate-limit and budget errors rather than an ever-growing in-memory queue.

The lever at that point is more gateway replicas and a cheaper primary in the team policy. It is not a larger Postgres.

## 16. Security and privacy

- Team keys are stored as hashes. The plaintext is returned once, from create-key or from the eval hook.
- Vendor keys are environment variables on the gateway only.
- PII replacement happens before the cache key is embedded, before the vendor request is built, and before the trace event is serialized.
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
