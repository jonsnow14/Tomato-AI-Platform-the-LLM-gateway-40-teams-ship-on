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

The public URL is `PUBLIC_ORIGIN`. Caddy is the only process that publishes ports, and it publishes 80 and 443. `/healthz` and `/v1/*` go to the gateway. `/api/eval/*`, `/api/prompts`, `/admin`, and `/dashboard` go to the control plane.

This repository is built on a machine that does not deploy that URL. On the VM that will:

```bash
cp .env.example .env
# Put the vendor keys in .env on that host. Do not commit .env.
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
| `PUBLIC_ORIGIN` | The origin judges call. One host for chat, eval, prompts, and the dashboard. |

Provider names used by routing and by `X-Tomato-Chaos: fail-provider=<name>` are `xai`, `groq`, `sarvam`, and `openai`. `auto` and an unknown model id follow the team policy. A known model id stays on the provider that lists it. The policy defaults are:

| Provider | Cheapest | Fastest | Best quality |
| --- | --- | --- | --- |
| xai | grok-4.3 | grok-4.3 | grok-4.7 |
| groq | openai/gpt-oss-20b | openai/gpt-oss-20b | openai/gpt-oss-120b |
| sarvam | sarvam-105b | deepseekv4.1-flash-1017-interactive | sarvam-105b |
| openai | gpt-6-luna | gpt-6.1-terra | gpt-6.3-astra |

The judge checks call `PUBLIC_ORIGIN` only:

```bash
PUBLIC_ORIGIN=https://your-public-origin uv run pytest tests/test_judge.py
```

Set `TOMATO_EVAL_HOOKS=1` on that origin before the run. The other files under `tests/` call the apps in process. When `PUBLIC_ORIGIN` is unset, `tests/test_judge.py` starts a local origin for the duration of that file so the same checks can run on a build machine.

The two load-test numbers are not in this section yet.
