# Tomato AI Platform — Architecture

Tomato is a multi-tenant OpenAI-compatible LLM gateway, control plane, evaluation runner, observability pipeline, and reference refund agent. Full service-by-service design details live in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

## System Diagram

```text
                          +------------------------------------+
                          |        Vercel Hobby (HTTPS)        |
                          |   tomato-ai-platform-one.vercel    |
                          |  Rewrites /healthz, /v1/*, /admin, |
                          |  /dashboard, /api/*, /mcp (no CDN) |
                          +-----------------+------------------+
                                            | HTTPS
                                            v
+-----------------------------------------------------------------------------------+
|                    Render Free Single-Process Service (scripts/render_app.py)     |
|                                                                                   |
|  +------------------+   +-------------------------+   +------------------------+  |
|  | Gateway (/v1/*)  |   | Control Plane           |   | Refund Agent           |  |
|  | - Auth & RPM     |   | - /admin, /dashboard    |   | - /api/agent/refund    |  |
|  | - PII redaction  |   | - /api/prompts, /eval/* |   | - Reversible PII map   |  |
|  | - Semantic cache |   | - /mcp & /api/eval/mcp  |   | - Calls Gateway only   |  |
|  | - Routing/Retry  |   | - Read-only judge view  |   |   (no vendor keys)     |  |
|  | - Circuit breaker|   +------------+------------+   +-----------+------------+  |
|  | - JSON repair    |                |                            |               |
|  +--------+---------+                |                            |               |
|           | async XADD               |                            |               |
|           v                          v                            |               |
|  +------------------+   +-------------------------+               |               |
|  | Trace Worker     |   | Eval Runner             |               |               |
|  | - Drains Redis   |   | - Compares prompt v1/v2 |               |               |
|  | - Writes traces  |   |   across models via GW  |               |               |
|  | - Writes cache   |   +-------------------------+               |               |
|  +--------+---------+                                             |               |
+-----------|-------------------------------------------------------|---------------+
            |                                                       |
     +------+----------------------+                         +------+-------------+
     |                             |                         |                    |
     v                             v                         v                    v
+-------------------+   +---------------------+   +--------------------+   +-------------+
| Upstash Redis     |   | Neon Postgres 16    |   | LLM Providers      |   | Local Mock  |
| - Key snapshots   |   | + pgvector          |   | - Sarvam (live)    |   | (judge/demo |
| - RPM & budgets   |   | - teams, api_keys   |   | - Gemini (live)    |   |  mode only) |
| - Budget holds    |   | - traces, shadow    |   | - Groq/xAI/OpenAI  |   +-------------+
| - Circuit breaker |   | - prompts, evals    |   +--------------------+
| - Trace stream    |   | - cache_entries     |
+-------------------+   | - orders            |
                        +---------------------+
```

An alternative multi-container Docker Compose deployment (Caddy + separate gateway, control, worker, eval runner, agent, Postgres, and Redis containers) is defined in `docker-compose.yml`.

## Request Hot Path (`POST /v1/chat/completions`)

1. **Authentication:** Bearer `tomato_...` key is hashed (SHA-256) and resolved from the Redis snapshot (falling back to Postgres on miss).
2. **Guardrails (pre-provider):** Blocked topics return HTTP 400 `policy_violation`. Email, PAN, Aadhaar, and Indian phone numbers are redacted one-way to `[EMAIL]`, `[PAN]`, `[AADHAAR]`, `[PHONE]`.
3. **Rate limit & budget hold:** Atomic Redis Lua scripts enforce per-key RPM and reserve estimated INR + token cost for the request. Exceeding either returns HTTP 429 before any provider call.
4. **Semantic cache lookup:** Cache-eligible non-tool requests embed the prompt locally with FastEmbed (`sentence-transformers/all-MiniLM-L6-v2`, 384-dim) and query `cache_entries` in pgvector, scoped strictly by `team_id`, `policy_key`, `system_hash`, `schema_hash`, and `expires_at > now()`.
5. **Routing, retries & circuit breaker:** Providers are ordered by team policy (`cheapest`, `fastest`, `best_quality`), with explicit known model IDs pinned to their provider. `X-Tomato-Chaos: fail-provider=<name>` skips a provider without tripping its breaker. Retries handle 429 (honoring `Retry-After`), 5xx, and timeouts; upstream 401/403 credential or credit errors fail over immediately to the next configured provider and record a breaker failure, while client 4xx errors (`400`, `422`, etc.) are returned directly.
6. **JSON schema validation:** When `response_format` specifies a JSON schema, invalid responses trigger at most one repair retry on the same provider/model.
7. **Settlement & async trace:** Actual provider token usage settles the Redis hold; the redacted trace and cache payload are enqueued to the Redis stream so Postgres writes stay off the hot path.

## Data Model

### PostgreSQL 16 + pgvector (`migrations/`)
- **`teams`**: `id`, `name`, `rpm`, `budget_inr`, `budget_tokens`, `policy`, `blocked_topics`, `shadow_model`, `cache_enabled`, `cache_ttl_seconds`, `cache_threshold`.
- **`api_keys`**: `id`, `team_id`, `key_hash` (SHA-256 only; plaintext never stored), `rpm`, `revoked_at`.
- **`traces`**: `request_id`, `team_id`, `key_id`, `policy`, `provider`, `fallback_from`, `requested_model`, `outbound_model`, `status`, `error_type`, `latency_ms`, `ttft_ms`, `prompt_tokens`, `completion_tokens`, `inr`, `usage_source`, `cache_hit`, `pii_redactions`, `messages` (redacted).
- **`shadow_runs`**: primary vs. shadow model latency, cost, and response comparison rows.
- **`prompts`, `prompt_versions`, `eval_datasets`, `eval_runs`, `eval_results`**: immutable versioned prompt templates, active version promotion, and multi-model evaluation comparisons.
- **`cache_entries`**: `team_id`, `embedding vector(384)` (HNSW cosine index), `user_text`, `answer`, `policy_key`, `system_hash`, `schema_hash`, `expires_at`.
- **`orders`**: synthetic customer orders used by the refund agent (`1001` refundable, isolated demo orders for public sessions).
- **`demo_sessions`**: time-limited (24h) isolated public demo sessions with automatic expiry cleanup.

### Redis
- `auth:key:<sha256>` — team/key policy & budget snapshot.
- `rpm:<key_id>:<window>` — sliding/fixed-window per-key request counter.
- `budget:<team_id>` & `hold:<request_id>` — atomic INR/token balance and in-flight holds.
- `breaker:<provider>:*` — failure event window, open state, and half-open probe lock.
- `traces` stream — asynchronous trace and semantic-cache ingestion queue.
- `prompts:active:<name>` — active prompt template cache invalidated on promotion.

## Key Architectural Trade-offs

| Decision | Chosen approach | Trade-off & rationale |
| --- | --- | --- |
| **Deployment topology** | Single-process Render Free service (`scripts/render_app.py`) behind Vercel Hobby rewrites, with Docker Compose as a local/VM alternative. | Eliminates inter-service network hops and runs within free-tier memory limits without a payment card, at the cost of cold starts on Render Free and shared process fate. |
| **Budget & RPM enforcement** | Atomic Redis Lua holds before provider calls, settled from provider usage afterward. | Keeps the hot path fast and prevents concurrent overspend without locking Postgres rows; requires TTL-based hold expiry if a process crashes mid-request. |
| **Observability pipeline** | Asynchronous Redis Stream -> background trace worker -> Postgres. | Prevents slow database writes from stalling streaming responses; under extreme bursts, a short enqueue timeout can drop traces unless tuned (see [performance documentation](docs/performance-improvement.md)). |
| **Semantic cache embeddings** | Local FastEmbed (`sentence-transformers/all-MiniLM-L6-v2`) + pgvector HNSW. | Zero per-lookup external API cost and no data sent to third-party embedding vendors; uses ~150 MB RAM and ~15–20 ms CPU per lookup. |
| **PII redaction** | One-way regex redaction in the gateway; reversible request-scoped token map (`[PHONE_1]`) only inside the refund agent. | Guarantees raw phone/email/Aadhaar/PAN never reach LLM vendors or trace storage while still letting the refund agent look up orders by phone. |
| **Judge & MCP access** | Dedicated read-only `judge` Basic auth (default-deny allowlist + response sanitizer) covering `/admin`, `/dashboard`, `/mcp`, and `/api/eval/mcp`, plus an isolated mock demo. | Lets judges inspect real dashboards and call the live `top_spend` MCP tool without exposing admin write privileges, secrets, or uncontrolled live LLM spend. |
| **Upstream 401/403 handling** | Treated as provider-level failure (immediate fallback + breaker failure) while `400`/`422` remain final client errors. | Prevents an invalid key or exhausted vendor credit balance from breaking multi-provider availability while preserving accurate client error reporting. |

For detailed diagrams, sequence flows, and 10× scaling limits, see [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).
