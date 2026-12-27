# Tomato AI Platform

Internal LLM gateway for Tomato's product teams. One OpenAI-compatible API in front of xAI, Groq, Sarvam, and OpenAI.

## Table of contents

1. [How to clone the repo](#how-to-clone-the-repo)
2. [Problem statement](#problem-statement)
3. [Solution approach](#solution-approach)
4. [Run](#run)

## How to clone the repo

```bash
git clone https://github.com/jonsnow14/Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on.git
cd Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on
```

The design docs are in `docs/`:

- [Roadmap](docs/roadmap.md) — build order, phases, and the judge contract
- [Architecture](docs/ARCHITECTURE.md) — services, data flow, and diagrams

## Problem statement

Tomato has 40 product teams calling LLM providers directly. Spend is hard to predict. One provider outage took customer support down for three hours. Nobody can say which prompt version is live, and customer phone numbers land in vendor logs.

The platform has to give every team one API: streaming chat and tool calls, routing with fallback, budgets, a semantic cache, PII guardrails, a prompt registry with evals, and a trace for every request. A refund agent has to run on that API and never hold a vendor key.

The full brief is in [docs/contest-description.md](docs/contest-description.md).

## Solution approach

Teams call `POST /v1/chat/completions` with a team bearer key. Caddy is the only public listener. The gateway routes by a team policy (`cheapest`, `fastest`, or `best_quality`), retries the chosen provider, then falls back to the next one with a model id that provider actually lists. A circuit breaker in Redis stops a dead vendor from being called on every request. A chaos header forces that path for one call so the outage behaviour can be tested.

Redis holds API-key snapshots, the per-key rate limit, team budgets, and in-flight holds. Postgres holds teams, prompts, traces, and the semantic cache. A trace worker writes those rows after the response, so a slow database cannot stall a completion. Guardrails redact phone, email, Aadhaar, and PAN before the vendor call and before anything is logged. The refund agent keeps a request-scoped map from a placeholder such as `[PHONE_1]` back to the raw value, and it uses that map only when it runs `search_orders`.

The build schedule and the exact judge contract are in the [roadmap](docs/roadmap.md). Service boundaries, the hot path, the data model, and the diagrams are in the [architecture](docs/ARCHITECTURE.md).

## Run

The public origin, `PUBLIC_ORIGIN`, is the Vercel project's `https://….vercel.app` URL. The Docker Compose stack runs on a free always-on VM, and Vercel rewrites public requests to that VM. On the VM, Caddy is the only process that publishes ports, and it publishes 80 and 443. `/healthz` and `/v1/*` go to the gateway. `/api/eval/*`, `/api/prompts`, `/admin`, and `/dashboard` go to the control plane.

This repository is built on a machine that does not deploy that URL. On the VM that will:

```bash
cp .env.example .env
# Put the vendor keys in .env on that host. Do not commit .env.
# On the VM, also set VM_PUBLIC_IP to the VM's public IP address.
docker compose up --build --wait
```

`docker compose up` starts Postgres, Redis, the gateway, the control plane, the trace worker, and Caddy. The eval runner (`python -m eval_runner`) and the refund agent (`python -m agent`) are separate processes. They are not Compose services. They call the gateway and do not hold vendor keys.

The host `.env` names are:

| Name | Role |
| --- | --- |
| `XAI_API_KEY` | xAI vendor key. Empty skips that provider. |
| `GROQ_API_KEY` | Groq vendor key. Empty skips that provider. |
| `SARVAM_API_KEY` | Sarvam vendor key. Empty skips that provider. |
| `OPENAI_API_KEY` | OpenAI vendor key. Empty skips that provider. |
| `USD_INR` | Rupees per US dollar. The example uses 84. |
| `DATABASE_URL` | Postgres for teams, prompts, traces, and the cache. |
| `REDIS_URL` | Redis for keys, RPM, budgets, the breaker, and traces. |
| `TOMATO_EVAL_HOOKS` | `1` turns on `POST /api/eval/team` and `GET /api/eval/providers`. The default is `0`, which returns 404. |
| `VM_PUBLIC_IP` | The VM's public IPv4 or IPv6 address, without a scheme, port, or brackets. Leave empty for local development. |
| `PUBLIC_ORIGIN` | The Vercel project's `https://….vercel.app` URL. One host for chat, eval, prompts, and the dashboard. |

Provider names used by routing and by `X-Tomato-Chaos: fail-provider=<name>` are `xai`, `groq`, `sarvam`, and `openai`. `auto` and an unknown model id follow the team policy. A known model id stays on the provider that lists it. The policy defaults are:

| Provider | Cheapest | Fastest | Best quality |
| --- | --- | --- | --- |
| xai | grok-4.3 | grok-4.3 | grok-4.7 |
| groq | openai/gpt-oss-20b | openai/gpt-oss-20b | openai/gpt-oss-120b |
| sarvam | sarvam-105b | deepseekv4.1-flash-1017-interactive | sarvam-105b |
| openai | gpt-6-luna | gpt-6.1-terra | gpt-6.3-astra |

The judge checks call `PUBLIC_ORIGIN` only:

```bash
PUBLIC_ORIGIN=https://your-project.vercel.app uv run pytest tests/test_judge.py
```

Set `TOMATO_EVAL_HOOKS=1` on that origin before the run. The other files under `tests/` call the apps in process. When `PUBLIC_ORIGIN` is unset, `tests/test_judge.py` starts a local origin for the duration of that file so the same checks can run on a build machine.

### Vercel public origin

The Vercel Hobby project is only the public front door. Its root directory is `deploy/vercel`, which contains static files and rewrite configuration. The gateway, control plane, Postgres, Redis, and workers remain in Docker Compose on the VM. Use a VM that remains free through 31 January, and keep Vercel on the Hobby plan.

1. On the VM, set `VM_PUBLIC_IP` in `.env` to the VM's stable public IP address, then start Compose as described above. Keep vendor keys in the VM's `.env`. Allow inbound TCP traffic to Caddy on ports 80 and 443 only, besides administrative SSH. Both ports must be reachable from the internet for Let's Encrypt validation and renewal.
2. From the repository root, generate the Vercel rewrites with the VM's actual origin:

   ```bash
   VM_ORIGIN=https://<VM-public-IP> python3 scripts/vercel_config.py
   ```

   This writes `deploy/vercel/vercel.json`. The generator accepts only HTTPS upstreams on port 443 and rejects HTTP upstreams. For IPv6, enclose the address in brackets, for example `https://[2001:db8::1]`. The checked-in default fails its build until this command is run. Do not put vendor keys in the Vercel project.

   Before generating the configuration, verify the VM certificate without disabling TLS verification:

   ```bash
   curl --fail https://<VM-public-IP>/healthz
   docker compose logs caddy
   ```
3. Create or link a Vercel Hobby project from `deploy/vercel`, then deploy that directory:

   ```bash
   cd deploy/vercel
   vercel link
   vercel --prod
   ```

   If the project is connected to Git instead, set its Root Directory to `deploy/vercel` and include the generated `vercel.json` in the repository. Regenerate the file and redeploy whenever the VM origin changes.
4. Disable Vercel Deployment Protection for the production URL so an incognito visitor can open it. Use the project's `vercel.app` URL; do not attach a custom domain to the VM.
5. Set `PUBLIC_ORIGIN` in the VM's `.env` to that Vercel URL and run `docker compose up -d --wait` on the VM.
6. In an incognito window, open `/healthz` on the Vercel URL. With `TOMATO_EVAL_HOOKS=1` on the VM, run the judge checks above.

### HTTPS on the VM

When `VM_PUBLIC_IP` is set, Compose starts Caddy 2.11.9 with `deploy/Caddyfile.vm`. Caddy requests a free, publicly trusted [Let's Encrypt IP address certificate](https://letsencrypt.org/2026/01/15/6day-and-ip-general-availability) using the `shortlived` profile. No custom domain or paid service is needed. These certificates last 160 hours, and Caddy renews them automatically while it is running. Certificates persist in the `caddy-data` volume; do not remove that volume during updates.

In VM mode, port 443 serves the application over HTTPS, and port 80 redirects application requests to HTTPS with status 308. Caddy handles HTTP-01 challenges on port 80 and TLS-ALPN-01 challenges on port 443 automatically. Let's Encrypt does not support DNS-01 for IP addresses. If the VM's public IP changes, update `VM_PUBLIC_IP`, recreate the Caddy container, regenerate the Vercel configuration, and redeploy Vercel.

When `VM_PUBLIC_IP` is empty, Compose uses `deploy/Caddyfile` for local development: HTTP on port 80 and HTTPS on `localhost` with Caddy's internal certificate. If `PUBLIC_ORIGIN` is an HTTPS URL and `VM_PUBLIC_IP` is empty, Caddy refuses to start rather than exposing the local HTTP configuration on a public deployment.

The rewrites preserve the path, method, query string, and body for `/healthz`, `/v1/*`, `/api/eval/*`, `/api/prompts`, `/api/prompts/*`, `/admin`, and `/dashboard`. Admin and dashboard subpaths are also forwarded. CDN caching is disabled for these responses.

### Load test

Set `DATABASE_URL` to a Postgres server where the user can create and drop databases, and set `REDIS_URL`, then run:

```bash
uv run python -m scripts.load_overhead
```

The command creates and drops its own database, uses a private Redis server or an empty Redis logical database, and sends all provider calls to a local mock. It warms up with 50 streams and then measures 50 concurrent tool streams.

- Tool-stream gateway overhead p95: **980.69 ms** (target: under 50 ms; this run missed the target).
- Cache-eligible lookup p95: **15.02 ms** (50 lookups using the offline hash embedder, because FastEmbed weights were not available locally; no 50 ms target).

### Admin, shadow, and MCP

Open `/admin` on the control plane to create teams and API keys, set budgets and routing policies, set blocked topics, and promote prompts. Set a team's shadow model in its policy form. The team page shows recent shadow comparisons beside the primary request.

Start the spend MCP server over stdio with `DATABASE_URL` set:

```bash
uv run python -m mcp_spend
```

Its `top_spend` tool accepts a UTC day as `YYYY-MM-DD`, or `yesterday`.
