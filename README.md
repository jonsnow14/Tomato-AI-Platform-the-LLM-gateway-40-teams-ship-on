# Tomato AI Platform

Internal LLM gateway for Tomato's product teams. One OpenAI-compatible API in front of xAI, Groq, Sarvam, and OpenAI.

## Table of contents

1. [How to clone the repo](#how-to-clone-the-repo)
2. [Problem statement](#problem-statement)
3. [Solution approach](#solution-approach)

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
