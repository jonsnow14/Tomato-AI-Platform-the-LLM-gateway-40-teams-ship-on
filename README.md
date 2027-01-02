# Tomato AI Platform

Internal LLM gateway for Tomato's product teams. One OpenAI-compatible API in front of xAI, Groq, Sarvam, OpenAI, and optional Google Gemini.

**Live deployment:** [https://tomato-ai-platform-one.vercel.app/](https://tomato-ai-platform-one.vercel.app/) · [Health check](https://tomato-ai-platform-one.vercel.app/healthz) · [Read-only judge login](#test-logins)

As of 27 December 2026, the deployment serves health checks, read-only judge views, isolated demo sessions, and live completions from two providers, Sarvam (`sarvam-105b`, `deepseekv4.1-flash-1017-interactive`) and Google Gemini (`gemini-3.5-flash-lite`), with Neon Postgres (pgvector) and Upstash Redis connected. See [ARCHITECTURE.md](ARCHITECTURE.md) for the system diagram, data model, and trade-offs.

## Table of contents

- [Project structure](#project-structure)

1. [How to clone the repo](#how-to-clone-the-repo)
2. [Quick start](#quick-start)
3. [Problem statement](#problem-statement)
4. [Solution approach](#solution-approach)
5. [Run](#run)
6. [Feature status](#feature-status)
7. [Test logins](#test-logins)
8. [AI usage log](#ai-usage-log)
9. [Project submission checklist](#project-submission-checklist)

## Project structure

An overview of the repository. Some folders list only representative files; tests, migrations and other repetitive folders are summarized.

```text
.
├── .dockerignore                # Files excluded from Docker builds
├── .env.example                 # Template for environment configuration
├── .gitignore                   # Files kept out of Git
├── .python-version              # Python version for the project
├── Dockerfile                   # Container image for the services, starting the gateway by default
├── Dockerfile.render            # Container image for the Render deployment
├── ARCHITECTURE.md              # System diagram, data model and trade-offs
├── README.md                    # Project overview and usage guide
├── admin                        # Server-rendered admin pages
│   └── pages.py                 # HTML for the admin pages
├── agent                        # Refund agent
│   ├── __main__.py              # Start the refund agent on port 8090
│   ├── app.py                   # HTTP entry point for the refund agent
│   ├── loop.py                  # Refund tool loop using models through the gateway
│   ├── orders.py                # Mock order tools used by the refund agent
│   └── tokens.py                # Request-scoped token map for the refund agent
├── control                      # Control plane: teams, keys, policies, prompts and dashboard
│   ├── __main__.py              # Start the control process on port 8081
│   ├── admin.py                 # Manage teams, API keys, budgets and policies
│   ├── app.py                   # Assemble the control plane app
│   ├── dashboard.py             # Dashboard queries over stored data in Postgres
│   ├── demo.html                # Web page for the public demo
│   ├── demo.py                  # Isolated self-service demo sessions
│   ├── hooks.py                 # Optional evaluation hooks for judges
│   ├── mcp.py                   # Authenticated HTTPS transport for the spend MCP server
│   ├── prompts.py               # Prompt registry and evaluation job records
│   └── security.py              # Control plane authentication and team-creation limits
├── deploy                       # Reverse proxy, backup and public deployment configuration
│   ├── Caddyfile                # Route incoming requests to the gateway and control plane
│   ├── Caddyfile.vm             # Public ingress configuration for a VM
│   ├── backup.env.example       # Template for backup configuration
│   ├── backup.sh                # Back up Postgres and Redis
│   ├── caddy-start.sh           # Start Caddy for local development or public VM HTTPS
│   ├── systemd                  # Daily backup service and timer
│   └── vercel                   # Vercel front-door configuration and landing page
├── docker-compose.yml           # Run the full stack with Docker Compose
├── docs                         # Architecture, contest description and solution roadmap
│   ├── ARCHITECTURE.md          # Services, data flow and system design
│   ├── contest-description.md   # Contest problem statement
│   ├── performance-improvement.md # Gateway performance improvements and trace reliability
│   └── roadmap.md               # Build order, phases and judge contract
├── eval_runner                  # Prompt and model comparison jobs
│   ├── __main__.py              # Start the evaluation runner
│   └── runner.py                # Compare prompt versions across models through the gateway
├── gateway                      # OpenAI-compatible data plane
│   ├── __main__.py              # Start the gateway process on port 8080
│   ├── app.py                   # Assemble the gateway app
│   ├── chat.py                  # OpenAI-compatible chat completions
│   ├── demo.py                  # Restrict public demo keys to the mock provider
│   ├── judge.py                 # Select the private verification provider
│   └── shadow.py                # Send shadow copies of completions to another model
├── mcp_spend                    # MCP server for team spending
│   ├── __main__.py              # Run the spend MCP server over stdin and stdout
│   └── server.py                # Report which team spent the most on a given day
├── migrations                   # Ordered SQL migrations for the Postgres database
├── pyproject.toml               # Project metadata and dependencies
├── render.yaml                  # Render Blueprint for the hosted service
├── requirements.txt             # Pinned runtime dependencies exported by uv
├── scripts                      # Setup, local startup and load-testing scripts
│   ├── init_local_env.py        # Create local environment configuration
│   ├── judge_mock.py            # Deterministic provider for authenticated verification
│   ├── load_overhead.py         # Measure streaming overhead and cache-lookup latency
│   ├── local_native.py          # Run locally without Docker
│   ├── render_app.py            # Run the whole application in one process on Render
│   ├── vercel_config.py         # Generate Vercel front-door configuration for the VM
│   └── verify_live.py           # Repeatable public and live verification checks
├── shared                       # Code shared by the gateway, control plane and workers
│   ├── auth.py                  # Resolve team API keys through Redis and Postgres
│   ├── breaker.py               # Per-provider circuit breaker shared through Redis
│   ├── budgets.py               # Requests-per-minute limits and team budgets
│   ├── cache.py                 # Semantic cache lookup and replay
│   ├── embed.py                 # Local embeddings for the semantic cache
│   ├── fast_redis.py            # Pipelined Redis client for hot-path gateway commands
│   ├── http_pool.py             # Keep-alive HTTP connection pool for upstream providers
│   ├── keys.py                  # Team API keys stored as hashes
│   ├── migrate.py               # Apply database migrations in order
│   ├── prompts.py               # Resolve and render prompt versions
│   ├── providers.py             # Catalog of model providers
│   ├── redact.py                # Redact personal information from requests
│   ├── routing.py               # Choose providers and models according to policy
│   ├── traces.py                # Publish trace events to a Redis stream
│   └── usage.py                 # Remember provider usage from a completion
├── tests                        # Automated tests for the platform
├── uv.lock                      # Locked dependency versions for uv
└── worker                       # Background trace consumer
    └── consumer.py              # Insert Redis stream traces into the database
```

## How to clone the repo

```bash
git clone --branch main https://github.com/jonsnow14/Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on.git
cd Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on
```

The design docs are in `docs/`:

- [Roadmap](docs/roadmap.md) — build order, phases, and the judge contract
- [Architecture overview](ARCHITECTURE.md) — system diagram, data model, and trade-offs (full detail in [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md))

The default `main` branch contains the production implementation. Development takes place on `dev`.

## Quick start

This section takes you from a fresh clone to a working local application. You do not need an account with the project owner, a cloud account, or a model-provider key to try the features with the built-in mock provider. Mock responses are deterministic test responses and carry the header `X-Tomato-Provider-Mode: mock`. Add your own provider keys when you want real model responses.

### Prerequisites

- Git, curl, and Python 3.9 or later for the configuration and command-line examples.
- A Bash terminal on Linux or macOS. On Windows, use WSL 2 with Docker Desktop integration.
- **Docker option:** Docker Engine with Docker Compose v2 (`docker compose version`), or Docker Desktop.
- **Native option, without Docker:** [uv](https://docs.astral.sh/uv/getting-started/installation/), PostgreSQL 16 or later including the server binaries (`initdb` and `pg_ctl`), the matching pgvector extension, and Redis 7 or later. uv installs the Python 3.12 version used by the application.
- Internet access for the first download of dependencies and the FastEmbed model.

The application creates and updates its database schema automatically at startup. No separate migration command or frontend build is required.

### 1. Clone and configure

```bash
git clone --branch main https://github.com/jonsnow14/Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on.git
cd Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on
python3 scripts/init_local_env.py
```

The configuration command creates `.env`, readable only by your user. It generates a database password and two different random tokens: `TOMATO_ADMIN_TOKEN` for administration and `TOMATO_JUDGE_TOKEN` for verification with the mock provider. It also sets `TOMATO_JUDGE_VIEW_PASSWORD` to the public read-only judge password described in [Test logins](#test-logins). It enables authentication and the test endpoints, and leaves all model-provider keys empty. It does not overwrite an existing `.env`. Do not commit this file.

### 2. Start the application

Choose **one** of the following options.

**Option A: Docker Compose**

```bash
docker compose up --build --wait
export BASE_URL=http://localhost
```

This starts Postgres with pgvector, Redis, the gateway, the control plane, the trace worker, the evaluation runner, the refund agent, the mock provider, and Caddy. Caddy serves the application at `http://localhost`.

If port 80 or 443 is already in use, use different host ports when creating the configuration. For a new checkout, replace the initialization command above with:

```bash
python3 scripts/init_local_env.py --http-port 18080 --https-port 18443
```

Then start Compose and set `export BASE_URL=http://localhost:18080`. If `.env` already exists, edit `HTTP_PORT`, `HTTPS_PORT`, and `PUBLIC_ORIGIN` in that file instead.

**Option B: native processes without Docker**

On Ubuntu 24.04, for example, install the database servers with:

```bash
sudo apt-get update
sudo apt-get install -y postgresql postgresql-contrib redis-server
```

Install the pgvector package matching your PostgreSQL server. On Ubuntu 24.04 with PostgreSQL 16:

```bash
sudo apt-get install -y postgresql-16-pgvector
```

On macOS with Homebrew, install `postgresql@16`, `pgvector`, and `redis`, and add PostgreSQL's `bin` directory to `PATH` if Homebrew requests it. You do not need to start system database services: the launcher creates its own private instances.

Install uv if it is not already installed:

```bash
curl -LsSf https://astral.sh/uv/install.sh | sh
```

If the installer adds uv to a directory that is not yet on your `PATH`, open a new terminal and return to the repository directory. Then install and run:

```bash
uv sync --frozen
uv run --frozen python -m scripts.local_native
```

Leave that terminal running. The native launcher reads `.env`, stores its database data in `.local-tomato/`, and runs the combined application on `http://localhost:8080`. It uses ports 55432 for Postgres, 56379 for Redis, and 8092 for the private mock provider. Run it as a non-root user.

In a second terminal, open the repository directory and set:

```bash
export BASE_URL=http://localhost:8080
```

The native launcher also accepts `--port`, `--postgres-port`, and `--redis-port` if those ports are occupied.

### 3. Check startup and load your tokens

Run the remaining commands from the repository root in the terminal where `BASE_URL` is set.

```bash
curl --fail --silent --show-error "$BASE_URL/healthz"
```

Wait until this returns `{"status":"ok","service":"gateway"}`. Then load the tokens without printing them:

```bash
tomato_env() {
  python3 - "$1" <<'PY'
import sys
from pathlib import Path
for line in Path(".env").read_text().splitlines():
    name, sep, value = line.partition("=")
    if sep and name.strip() == sys.argv[1]:
        print(value.strip().strip("\"'"))
        break
PY
}
export TOMATO_ADMIN_TOKEN="$(tomato_env TOMATO_ADMIN_TOKEN)"
export TOMATO_JUDGE_TOKEN="$(tomato_env TOMATO_JUDGE_TOKEN)"
```

Define a small helper for JSON requests:

```bash
tomato_json() {
  python3 -c 'import json,sys; print(json.load(sys.stdin)[sys.argv[1]])' "$1"
}
```

### 4. Create a team and API keys

Create a team as administrator:

```bash
TEAM_JSON=$(curl --fail --silent --show-error "$BASE_URL/admin/teams" \
  -H "X-Tomato-Admin-Token: $TOMATO_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"quickstart","rpm":60,"budget_inr":100,"budget_tokens":100000,"policy":"best_quality","blocked_topics":[]}')
export TEAM_ID=$(printf '%s' "$TEAM_JSON" | tomato_json team_id)
export TOMATO_API_KEY=$(printf '%s' "$TEAM_JSON" | tomato_json api_key)
unset TEAM_JSON
```

Create an additional key for the same team if needed:

```bash
export TOMATO_SECOND_KEY=$(curl --fail --silent --show-error "$BASE_URL/admin/teams/$TEAM_ID/keys" \
  -H "X-Tomato-Admin-Token: $TOMATO_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' -d '{}' | tomato_json api_key)
```

You can also create a temporary test team through the enabled test endpoint:

```bash
export TOMATO_TEST_KEY=$(curl --fail --silent --show-error "$BASE_URL/api/eval/team" \
  -H 'Content-Type: application/json' -d '{}' | tomato_json api_key)
```

API keys are returned only when created. The commands above save them in shell variables. To manage teams in a browser, open `$BASE_URL/admin` and sign in with username `admin` and your `TOMATO_ADMIN_TOKEN`. If you need to see that local token, run `tomato_env TOMATO_ADMIN_TOKEN` in a private terminal.

### 5. Send chat, streaming, and tool requests

The following requests use your locally generated judge token, so they work without provider keys. Remove the `X-Tomato-Judge-Token` header to use real providers after configuring them.

```bash
curl --fail --silent --show-error -i "$BASE_URL/v1/chat/completions" \
  -H "Authorization: Bearer $TOMATO_API_KEY" \
  -H "X-Tomato-Judge-Token: $TOMATO_JUDGE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"Hello Tomato"}]}'
```

Repeat the same request to exercise the semantic cache. Streaming response:

```bash
curl --fail --silent --show-error -N "$BASE_URL/v1/chat/completions" \
  -H "Authorization: Bearer $TOMATO_API_KEY" \
  -H "X-Tomato-Judge-Token: $TOMATO_JUDGE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"model":"auto","stream":true,"messages":[{"role":"user","content":"Stream a greeting"}]}'
```

The stream ends with `data: [DONE]`. Tool call:

```bash
curl --fail --silent --show-error "$BASE_URL/v1/chat/completions" \
  -H "Authorization: Bearer $TOMATO_API_KEY" \
  -H "X-Tomato-Judge-Token: $TOMATO_JUDGE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"What is the weather in Mumbai?"}],"tools":[{"type":"function","function":{"name":"get_weather","description":"Get the weather","parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}}]}'
```

The gateway returns the tool call; your client is responsible for executing it. To test fallback, add `-H 'X-Tomato-Chaos: fail-provider=xai'` to a chat request. List the provider names accepted by that header with:

```bash
curl --fail --silent --show-error "$BASE_URL/api/eval/providers"
```

### 6. Create, use, and promote prompts

```bash
export PROMPT_NAME="quickstart-$(date +%s)"
curl --fail --silent --show-error "$BASE_URL/api/prompts" \
  -H "X-Tomato-Admin-Token: $TOMATO_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"name\":\"$PROMPT_NAME\",\"template\":\"Answer briefly: {{word}}\",\"status\":\"active\"}"

curl --fail --silent --show-error "$BASE_URL/api/prompts/$PROMPT_NAME/versions" \
  -H "X-Tomato-Admin-Token: $TOMATO_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"template":"Answer with one word: {{word}}"}'

curl --fail --silent --show-error "$BASE_URL/api/prompts/$PROMPT_NAME/promote" \
  -H "X-Tomato-Admin-Token: $TOMATO_ADMIN_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"version":2}'

curl --fail --silent --show-error "$BASE_URL/v1/chat/completions" \
  -H "Authorization: Bearer $TOMATO_API_KEY" \
  -H "X-Tomato-Judge-Token: $TOMATO_JUDGE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"model\":\"auto\",\"messages\":[{\"role\":\"user\",\"content\":\"Hello\"}],\"prompt\":{\"name\":\"$PROMPT_NAME\",\"version\":\"active\",\"variables\":{\"word\":\"pong\"}}}"
```

### 7. Run an evaluation

```bash
export DATASET_ID=$(curl --fail --silent --show-error "$BASE_URL/api/eval/datasets" \
  -H "X-Tomato-Judge-Token: $TOMATO_JUDGE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"name":"quickstart","cases":[{"variables":{"word":"pong"},"expected":"pong"}]}' | tomato_json id)

export RUN_ID=$(curl --fail --silent --show-error "$BASE_URL/api/eval/runs" \
  -H "X-Tomato-Judge-Token: $TOMATO_JUDGE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d "{\"dataset_id\":\"$DATASET_ID\",\"prompt\":\"$PROMPT_NAME\",\"version_a\":1,\"version_b\":2,\"model_a\":\"grok-4.7\",\"model_b\":\"openai/gpt-oss-20b\"}" | tomato_json id)

python3 - <<'PY'
import json, os, time, urllib.request
url = os.environ["BASE_URL"] + "/api/eval/runs/" + os.environ["RUN_ID"]
request = urllib.request.Request(url, headers={"X-Tomato-Judge-Token": os.environ["TOMATO_JUDGE_TOKEN"]})
for _ in range(60):
    with urllib.request.urlopen(request, timeout=10) as response:
        result = json.load(response)
    if result["status"] in ("done", "failed"):
        print(json.dumps(result, indent=2))
        raise SystemExit(0 if result["status"] == "done" else 1)
    time.sleep(1)
raise SystemExit("Evaluation did not finish within 60 seconds")
PY
```

An evaluation created with the admin token uses live providers. An evaluation created with the judge token uses the mock provider.

### 8. Run the refund agent and view traces

With the native launcher:

```bash
curl --fail --silent --show-error "$BASE_URL/api/agent/refund" \
  -H "X-Tomato-Judge-Token: $TOMATO_JUDGE_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"message":"Please refund order 1001"}'
```

With Docker Compose, the refund agent is private and is called inside its container. For a mock refund with either startup option, use the isolated public demo described below.

Docker Compose live refund, after configuring a provider:

```bash
docker compose exec -T agent python -c 'import urllib.request; r=urllib.request.Request("http://127.0.0.1:8090/refund", data=b"{\"message\":\"Please refund order 1001\"}", headers={"Content-Type":"application/json"}); print(urllib.request.urlopen(r, timeout=60).read().decode())'
```

Open `$BASE_URL/dashboard` in your browser and sign in as `admin` with your admin token. Traces are written asynchronously and may take a moment to appear. You can also retrieve the dashboard with:

```bash
curl --fail --silent --show-error "$BASE_URL/dashboard" \
  -H "X-Tomato-Admin-Token: $TOMATO_ADMIN_TOKEN" -o /tmp/tomato-dashboard.html
```

### 9. Try the isolated demo

The local configuration also enables a restricted demo. Open `$BASE_URL/api/eval/demo` in a browser, or run:

```bash
export DEMO_KEY=$(curl --fail --silent --show-error "$BASE_URL/api/eval/demo" \
  -X POST -H 'Content-Type: application/json' -d '{}' | tomato_json api_key)

curl --fail --silent --show-error "$BASE_URL/api/eval/demo/refund" \
  -H "Authorization: Bearer $DEMO_KEY" \
  -H 'Content-Type: application/json' -d '{}'

curl --fail --silent --show-error "$BASE_URL/api/eval/demo/dashboard" \
  -H "Authorization: Bearer $DEMO_KEY"
```

### 10. Use real model providers

Create your own keys for at least two providers to test fallback between real services. For a zero-cost setup, use a [Groq](https://console.groq.com/keys) account on its free plan and a [Google AI Studio](https://aistudio.google.com/apikey) project on the Gemini API free tier. Do not enable paid billing if you need to avoid charges. Free-tier limits and availability depend on the provider.

Edit `.env` and set:

```dotenv
GROQ_API_KEY=your-groq-key
GEMINI_API_KEY=your-gemini-key
```

Restart the application with `docker compose up -d --wait`, or stop and restart the native launcher. Send the chat requests again without `X-Tomato-Judge-Token`. Normal requests return HTTP 503 when no live provider is configured; they do not silently switch to mock responses.

### 11. Run the tests

Install uv as described in the native option, then run `uv sync --frozen`.

Stop the application first. The full test suite starts its own mock provider on port 8092. Start only the native databases in one terminal (this requires the native database prerequisites even if you used Docker for the application):

```bash
uv run --frozen python -m scripts.local_native --databases-only
```

In another terminal, run the tests. You can also use any disposable Postgres database with pgvector and a Redis instance by setting `DATABASE_URL` and `REDIS_URL` and running `uv run --frozen pytest -q`.

```bash
uv run --frozen python - <<'PY'
import os, subprocess, sys
from urllib.parse import quote
from scripts.local_native import ROOT, read_env

env = os.environ.copy()
config = read_env(ROOT / ".env")
password = quote(config["POSTGRES_PASSWORD"], safe="")
env["DATABASE_URL"] = f"postgresql://tomato:{password}@127.0.0.1:55432/postgres"
env["REDIS_URL"] = "redis://127.0.0.1:56379/1"
for name in ("TOMATO_ADMIN_TOKEN", "TOMATO_JUDGE_TOKEN", "TOMATO_PUBLIC_DEMO", "PUBLIC_ORIGIN"):
    env.pop(name, None)
env["CACHE_EMBED"] = "hash"
raise SystemExit(subprocess.call([sys.executable, "-m", "pytest", "-q"], cwd=ROOT, env=env))
PY
```

Use a disposable local installation for tests. Some tests need additional local tools and may be skipped if those tools are unavailable. To run only the public judge checks against a running application, see [Verification checks](#verification-checks).

### 12. Stop, restart, or remove local data

Docker Compose:

```bash
docker compose logs --tail=100
docker compose down
```

`docker compose down` keeps the database volumes. Start again with `docker compose up -d --wait`. To permanently delete this local Compose installation's data:

```bash
docker compose down --volumes
```

Native launcher: press **Ctrl+C** in its terminal. It stops the application, Postgres, and Redis and preserves `.local-tomato/`. Run the same start command to restart. To permanently delete native data, stop the launcher first and then run `rm -rf .local-tomato` from the repository root.

Keep `.env` while retaining its database, because the database password is set when the database is first created.

### Troubleshooting

| Symptom | What to check |
| --- | --- |
| Port already in use | Stop the conflicting service or choose other ports as described above. |
| HTTP 401 | Check the team bearer key for chat, or the admin/judge header for management requests. Reload tokens in a new terminal. |
| HTTP 503, `provider_not_configured` | Add provider keys and restart, or include your local judge token to use mock verification. |
| HTTP 404 on test endpoints | Set `TOMATO_EVAL_HOOKS=1` and restart. |
| Native startup reports a missing vector extension | Install pgvector for the same PostgreSQL version as the server used by the launcher. |
| Native database or Redis startup fails | Read `.local-tomato/postgres.log` and `.local-tomato/redis.log`. |
| Docker service is unhealthy | Run `docker compose ps` and `docker compose logs --tail=100`. |

## Problem statement

Tomato has 40 product teams calling LLM providers directly. Spend is hard to predict. One provider outage took customer support down for three hours. Nobody can say which prompt version is live, and customer phone numbers land in vendor logs.

The platform has to give every team one API: streaming chat and tool calls, routing with fallback, budgets, a semantic cache, PII guardrails, a prompt registry with evals, and a trace for every request. A refund agent has to run on that API and never hold a vendor key.

The full brief is in [docs/contest-description.md](docs/contest-description.md).

## Solution approach

Teams call `POST /v1/chat/completions` with a team bearer key. Vercel is the public front door for the current deployment. In the alternative Docker Compose deployment, Caddy is the only public listener. The gateway routes by a team policy (`cheapest`, `fastest`, or `best_quality`), retries the chosen provider, then falls back to the next one with a model id that provider actually lists. A circuit breaker in Redis stops a dead vendor from being called on every request. A chaos header forces that path for one call so the outage behaviour can be tested.

Redis holds API-key snapshots, the per-key rate limit, team budgets, and in-flight holds. Postgres holds teams, prompts, traces, and the semantic cache. A trace worker writes those rows after the response, so a slow database cannot stall a completion. Guardrails redact phone, email, Aadhaar, and PAN before the vendor call and before anything is logged. The refund agent keeps a request-scoped map from a placeholder such as `[PHONE_1]` back to the raw value, and it uses that map only when it runs `search_orders`.

The build schedule and the exact judge contract are in the [roadmap](docs/roadmap.md). Service boundaries, the hot path, the data model, and the diagrams are in the [architecture](docs/ARCHITECTURE.md).

## Run

For local evaluation, use the [Quick start](#quick-start). The current public deployment uses Render, Neon, Upstash, and Vercel. The Docker Compose VM deployment is an alternative and is not the current public backend.


### Current deployment: Render and Vercel without a payment card

The chosen public deployment uses one **Render Free** web service, **Neon Free** Postgres 16 with pgvector, **Upstash Free** Redis, and **Vercel Hobby**. The VM instructions below remain available for the alternative Docker Compose deployment. The current public URL is [https://tomato-ai-platform-one.vercel.app/](https://tomato-ai-platform-one.vercel.app/), which forwards requests to the Render service at [https://tomato-ai-platform-m23m.onrender.com](https://tomato-ai-platform-m23m.onrender.com). Render, Neon, and Upstash are in Singapore. Render's `PUBLIC_ORIGIN` is set to the Vercel URL, and automatic deployment from Git is disabled, so later code changes require a manual Render deployment.

`render.yaml` defines one free web service built from `Dockerfile.render`. A single process serves the gateway, control plane, and authenticated refund agent, and runs the trace worker and eval runner. It listens on the `PORT` supplied by Render. FastEmbed is retained. Workers process existing work at startup and wake when new traces or evaluations arrive; they do not poll the databases while idle.

1. Create a Neon Free Postgres 16 project in Singapore. Copy its direct connection string, including `sslmode=require`, for `DATABASE_URL`. The existing project for this deployment is `tomato-ai-platform`.
2. Create an Upstash Free Redis database in Singapore. Copy the TLS `rediss://...` URL for `REDIS_URL`. Do not use the REST URL.
3. In Render, create a Blueprint from the repository's `render.yaml`, or create a Free Docker web service in Singapore with Dockerfile path `./Dockerfile.render` and health check `/healthz`. Use only the Free plan and do not attach a payment method.
4. Set `DATABASE_URL`, `REDIS_URL`, `GROQ_API_KEY`, and `GEMINI_API_KEY` in Render. Use only Groq and Gemini free-tier accounts without paid billing. Set `PUBLIC_ORIGIN` initially to a placeholder HTTPS URL and update it after creating Vercel. The Blueprint generates `TOMATO_ADMIN_TOKEN` and `TOMATO_JUDGE_TOKEN`. For a manually created service, generate two different strong tokens and also set `TOMATO_REQUIRE_ADMIN=1` and `TOMATO_EVAL_HOOKS=1`.
5. Check `https://<render-service>.onrender.com/healthz`. Generate the Vercel configuration:

   ```bash
   python3 scripts/vercel_config.py --origin https://<render-service>.onrender.com
   ```

6. Deploy `deploy/vercel` as a Vercel Hobby project with that root directory. Disable Deployment Protection for the production URL. Set `PUBLIC_ORIGIN` on Render to the stable production Vercel URL and redeploy.
7. Run the judge checks with the Vercel URL and `TOMATO_JUDGE_TOKEN`. Verify a normal chat request separately without that token to confirm live Groq responses.

The read-only judge login is enabled by default when this version is deployed, including on the existing Render service. No new environment variable or database migration is required. If an existing service explicitly sets `TOMATO_JUDGE_VIEW_PASSWORD` to an empty or different value, remove that setting or set it to `tomato-public-judge-view` and redeploy. To disable the login, set the variable to an empty value and redeploy.

The Blueprint builds from `main` and sets `TOMATO_PUBLIC_DEMO=1`. The existing Render service tracks `main`.

Render Free does not provide SSH. Call the refund agent through Vercel with `POST /api/agent/refund` and JSON `{"message": "refund order 1001"}`, sending either `X-Tomato-Admin-Token` or `X-Tomato-Judge-Token`. The judge token uses the private mock; the admin token uses the live provider.

Render sleeps after 15 minutes without inbound traffic. The first request afterward can take about a minute to wake the service. No local computer needs to remain running. Neon and Upstash retain the application data across Render restarts. To back up Neon, run `pg_dump` against its direct connection string and store the dump privately.


### Alternative Docker Compose deployment on a VM

The public origin, `PUBLIC_ORIGIN`, is the Vercel project's `https://….vercel.app` URL. The Docker Compose stack runs on a free always-on VM, and Vercel rewrites public requests to that VM. On the VM, Caddy is the only process that publishes ports, and it publishes 80 and 443. `/healthz` and `/v1/*` go to the gateway. `/api/eval/*`, `/api/prompts`, `/admin`, and `/dashboard` go to the control plane.

This repository is built on a machine that does not deploy that URL. On the VM that will:

```bash
python3 scripts/init_vm_env.py --public-ip <VM-public-IP>
# Add only GROQ_API_KEY from a Groq free-plan account to .env. Do not commit .env.
docker compose up --build --wait
```

The initialization script creates `.env` with mode 600 and generates separate database, admin, and verification secrets. It never overwrites an existing `.env`. Set the database password before the first start, because Postgres uses it only when initializing an empty data volume. Leave the xAI, Sarvam, and OpenAI keys empty for the free deployment, and keep shadow traffic disabled.

For local development, copy `.env.example` to `.env` and leave `VM_PUBLIC_IP` empty. An empty `POSTGRES_PASSWORD` uses the local development password `tomato`; an empty admin token leaves local control routes unprotected unless protection is otherwise required.

`docker compose up` starts Postgres, Redis, the gateway, the control plane, the trace worker, the eval runner, the refund agent, the private verification provider, and Caddy. The eval runner and refund agent call `http://gateway:8080` and do not hold vendor keys. Only Caddy publishes ports. Postgres and Redis store their data in persistent volumes, and Redis uses append-only persistence. Docker rotates each service's logs at 10 MB and keeps three files.

The host `.env` names are:

| Name | Role |
| --- | --- |
| `XAI_API_KEY` | xAI vendor key. Empty skips that provider. |
| `GROQ_API_KEY` | Groq vendor key. Empty skips that provider. |
| `SARVAM_API_KEY` | Sarvam vendor key. Empty skips that provider. |
| `OPENAI_API_KEY` | OpenAI vendor key. Empty skips that provider. |
| `GEMINI_API_KEY` | Optional Google Gemini vendor key. When set, Gemini is added to the live providers. |
| `TOMATO_PUBLIC_DEMO` | `1` enables the restricted, self-service mock demo. Default `0`. |
| `HTTP_PORT`, `HTTPS_PORT` | Host ports published by Compose. Defaults are 80 and 443. |
| `USD_INR` | Rupees per US dollar. The example uses 84. |
| `DATABASE_URL` | Postgres for teams, prompts, traces, and the cache. |
| `REDIS_URL` | Redis for keys, RPM, budgets, the breaker, and traces. |
| `TOMATO_EVAL_HOOKS` | `1` turns on `POST /api/eval/team` and `GET /api/eval/providers`. The default is `0`, which returns 404. |
| `VM_PUBLIC_IP` | The VM's public IPv4 or IPv6 address, without a scheme, port, or brackets. Leave empty for local development. |
| `PUBLIC_ORIGIN` | The Vercel project's `https://….vercel.app` URL. One host for chat, eval, prompts, and the dashboard. |
| `POSTGRES_PASSWORD` | URL-safe database password used by Postgres and every Compose service. |
| `TOMATO_ADMIN_TOKEN` | Password for administration, the dashboard, prompts, and evaluation management. Required on a public VM. |
| `TOMATO_REQUIRE_ADMIN` | Set to `1` to require admin authentication outside VM mode. |
| `TOMATO_JUDGE_TOKEN` | Separate secret that enables authenticated deterministic verification requests. |
| `TOMATO_JUDGE_VIEW_PASSWORD` | Separate browser password for username `judge`, with read-only access to Admin and the dashboard. Use `tomato-public-judge-view` for the published judge login. Enabled with this public password by default when unset; set to an empty value to disable. Use at least 8 characters and never reuse another credential. |
| `TOMATO_TEAM_CREATE_PER_MINUTE`, `TOMATO_TEAM_CREATE_PER_DAY` | Global limits for unauthenticated team creation on a protected deployment. Defaults are 20 and 200. |

Provider names used by routing and by `X-Tomato-Chaos: fail-provider=<name>` are `xai`, `groq`, `sarvam`, and `openai`, plus `gemini` when its key is configured. `auto` and an unknown model id follow the team policy. A known model id stays on the provider that lists it. The policy defaults are:

| Provider | Cheapest | Fastest | Best quality |
| --- | --- | --- | --- |
| xai | grok-4.3 | grok-4.3 | grok-4.7 |
| groq | openai/gpt-oss-20b | openai/gpt-oss-20b | openai/gpt-oss-120b |
| sarvam | sarvam-105b | deepseekv4.1-flash-1017-interactive | sarvam-105b |
| openai | gpt-6-luna | gpt-6.1-terra | gpt-6.3-astra |
| gemini (optional) | gemini-3.5-flash-lite | gemini-3.5-flash-lite | gemini-3.5-flash-lite |

### Verification checks

The judge checks call `PUBLIC_ORIGIN` only:

```bash
PUBLIC_ORIGIN=https://your-project.vercel.app uv run pytest tests/test_judge.py
```

For a protected deployment, export `TOMATO_JUDGE_TOKEN` in the shell running the checks before running this command. Do not put the token directly in a saved shell command or commit it. Requests with `X-Tomato-Judge-Token` use the private deterministic mock and return `X-Tomato-Provider-Mode: mock`. Evaluation runs created with that token use the same mock and do not change live routing quality ranks. Normal requests continue to use the configured live providers. Invalid verification tokens are rejected. The expired-hold check runs only locally because it changes the gateway clock and provider settings in process.

Set `TOMATO_EVAL_HOOKS=1` on that origin before the run. The other files under `tests/` call the apps in process. When `PUBLIC_ORIGIN` is unset, `tests/test_judge.py` starts a local origin for the duration of that file so the same checks can run on a build machine.

### Alternative VM deployment: Vercel public origin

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

### Alternative VM deployment: HTTPS

When `VM_PUBLIC_IP` is set, Compose starts Caddy 2.11.9 with `deploy/Caddyfile.vm`. Caddy requests a free, publicly trusted [Let's Encrypt IP address certificate](https://letsencrypt.org/2026/01/15/6day-and-ip-general-availability) using the `shortlived` profile. No custom domain or paid service is needed. These certificates last 160 hours, and Caddy renews them automatically while it is running. Certificates persist in the `caddy-data` volume; do not remove that volume during updates.

In VM mode, port 443 serves the application over HTTPS, and port 80 redirects application requests to HTTPS with status 308. Caddy handles HTTP-01 challenges on port 80 and TLS-ALPN-01 challenges on port 443 automatically. Let's Encrypt does not support DNS-01 for IP addresses. If the VM's public IP changes, update `VM_PUBLIC_IP`, recreate the Caddy container, regenerate the Vercel configuration, and redeploy Vercel.

When `VM_PUBLIC_IP` is empty, Compose uses `deploy/Caddyfile` for local development: HTTP on port 80 and HTTPS on `localhost` with Caddy's internal certificate. If `PUBLIC_ORIGIN` is an HTTPS URL and `VM_PUBLIC_IP` is empty, Caddy refuses to start rather than exposing the local HTTP configuration on a public deployment.

The rewrites preserve the path, method, query string, and body for `/healthz`, `/v1/*`, `/api/eval/*`, `/api/prompts`, `/api/prompts/*`, `/admin`, and `/dashboard`. Admin and dashboard subpaths are also forwarded. The generated Vercel configuration also forwards `/api/agent/refund`, which is implemented by the combined Render service and the native launcher. CDN caching is disabled for these responses.

### Administration and the private refund agent

On a public VM, the control plane requires authentication for `/admin`, `/dashboard`, prompts, and evaluation management. In a browser, sign in with username `admin` and the value of `TOMATO_ADMIN_TOKEN` as the password. API clients can send that value in `X-Tomato-Admin-Token`. The verification token can access prompts, evaluation management, and the dashboard, but not `/admin`.

Health checks and provider discovery remain public. `POST /api/eval/team` remains available without credentials when `TOMATO_EVAL_HOOKS=1`, subject to the global rate limits above. The limiter returns 429 when a limit is exceeded and 503 if Redis is unavailable. The VM refuses to start the public services without an admin token or with the default database password.

The refund agent is private. To request a decision, connect to the VM over SSH and run this from the repository directory:

```bash
docker compose exec -T agent python -c 'import json, urllib.request; r = urllib.request.Request("http://127.0.0.1:8090/refund", data=json.dumps({"message": "Please refund order 1001"}).encode(), headers={"Content-Type": "application/json"}); print(urllib.request.urlopen(r, timeout=60).read().decode())'
```

### Alternative VM deployment: backups

The following setup assumes the repository is in `/opt/tomato-ai-platform`. If it is elsewhere, change `WorkingDirectory` and `ExecStart` in `deploy/systemd/tomato-backup.service`.

```bash
sudo sh -c 'umask 077; set -C; openssl rand -hex 32 > /etc/tomato-backup.key'
sudo install -m 600 deploy/backup.env.example /etc/tomato-backup.env
sudo cp deploy/systemd/tomato-backup.service deploy/systemd/tomato-backup.timer /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now tomato-backup.timer
sudo systemctl start tomato-backup.service
```

Create the encryption key only once, and keep a separate copy of it somewhere safe. Backups run daily at 02:30 IST, with up to ten minutes of random delay. Each encrypted archive contains a Postgres custom-format dump and a Redis RDB snapshot. The script keeps seven local backups in `/var/backups/tomato`.

Local backups are lost if the VM disk is lost. For optional off-host backups, set `TOMATO_BACKUP_BUCKET` in `/etc/tomato-backup.env` to an Oracle Object Storage bucket within the free allowance, install the OCI CLI, and grant the VM's instance principal permission to write to that bucket. Configure a lifecycle rule to delete old objects from the bucket; the script prunes only local copies.

To restore Postgres into a separate test database:

```bash
umask 077
restore_dir=$(mktemp -d)
sudo openssl enc -d -aes-256-cbc -pbkdf2 -iter 200000 -in /var/backups/tomato/<backup-file>.tar.enc -pass file:/etc/tomato-backup.key -out "$restore_dir/backup.tar"
tar -xf "$restore_dir/backup.tar" -C "$restore_dir"
docker compose exec -T postgres createdb -U tomato tomato_restore_test
docker compose exec -T postgres pg_restore -U tomato -d tomato_restore_test --no-owner --exit-on-error < "$restore_dir/postgres.dump"
# After checking the restored data:
docker compose exec -T postgres dropdb -U tomato tomato_restore_test
```

Postgres and Redis snapshots are taken separately and are not a single cross-service transaction. Redis loads its append-only files in preference to an RDB snapshot. To restore Redis, preserve the existing Redis volume and copy the extracted `redis.rdb` to `dump.rdb` in a new, separate data directory. Start a separate Redis instance on that directory with append-only persistence disabled, verify the data, then enable append-only persistence on that instance and wait for its rewrite to finish before switching the application to it. Remove the temporary decrypted files after restoring.


### Load test

Set `DATABASE_URL` to a Postgres server where the user can create and drop databases, and set `REDIS_URL`, then run:

```bash
uv run python -m scripts.load_overhead
```

The command creates and drops its own database, uses a private Redis server or an empty Redis logical database, and sends all provider calls to a local mock. It warms up with 50 streams and then measures 50 concurrent tool streams.

- Tool-stream gateway overhead p95: **47.34 ms** median across 10 trials (Batch A median **45.50 ms**, best **34.76 ms**; down from **980.69 ms** / **1,338.61 ms** baseline median; target: under 50 ms; occasional spikes up to 83.56 ms occurred under heavy desktop background CPU load on a single worker).
- Trace reliability under 50 concurrent streams: **0 / 1,000 dropped** (100/100 enqueued in every trial; down from **387 / 400** dropped in baseline).
- Cache-eligible lookup p95: **55.22-69.50 ms** with zero-idle Postgres connections (**22.95-33.41 ms** with connection reuse) using the local **FastEmbed** (`Qdrant/all-MiniLM-L6-v2-onnx`) model (no 50 ms target; previously 15.02 ms with the offline `hash` fallback).
- Full before/after trial data and optimization steps are documented in [docs/performance-improvement.md](docs/performance-improvement.md).

### Admin, shadow, and MCP

Open `/admin` on the control plane to create teams and API keys, set budgets and routing policies, set blocked topics, and promote prompts. Set a team's shadow model in its policy form. The team page shows recent shadow comparisons beside the primary request.

Start the spend MCP server over stdio with `DATABASE_URL` set:

```bash
uv run python -m mcp_spend
```

The same MCP JSON-RPC 2.0 server is also exposed over authenticated HTTPS (accepting the read-only `judge` Basic auth, `X-Tomato-Judge-Token`, or admin credentials; unauthenticated requests return HTTP 401). On the public Vercel URL, use `POST /api/eval/mcp`; `POST /mcp` returns HTTP 404 through Vercel. Directly on the Render service ([https://tomato-ai-platform-m23m.onrender.com](https://tomato-ai-platform-m23m.onrender.com)), both `POST /mcp` and `POST /api/eval/mcp` work:

```bash
curl --fail --silent --show-error -u judge:tomato-public-judge-view   -X POST "https://tomato-ai-platform-one.vercel.app/api/eval/mcp"   -H 'Content-Type: application/json'   -d '{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"top_spend","arguments":{"day":"yesterday"}}}'
```

Its `top_spend` tool accepts a UTC day as `YYYY-MM-DD`, or `yesterday`.

## Feature status

"Implemented" means the code exists in this repository. The full local test suite passed 197 tests on 27 December 2026. Live checks below refer to the public Vercel URL on 27 December 2026.

| Requirement | Status |
| --- | --- |
| M1 Gateway | Implemented and verified live with Sarvam (`sarvam-105b`, `deepseekv4.1-flash-1017-interactive`) and Google Gemini (`gemini-3.5-flash-lite`): chat completions, SSE streaming, tool calls (including streaming tool calls), and per-team keys. |
| M2 Routing and resilience | Implemented: `cheapest`, `fastest`, `best_quality`, retries, 401/403 immediate provider fallback, circuit breaker, and `X-Tomato-Chaos`. Covered by automated tests; two live providers, Sarvam and Gemini, are configured on the public deployment. |
| M3 Budgets and rate limits | Implemented and verified live (429 on zero budget and zero RPM) plus automated tests verifying recorded usage matches provider token counts. |
| M4 Semantic cache | Implemented with real FastEmbed (`sentence-transformers/all-MiniLM-L6-v2`) + pgvector; automated tests verify hit, miss, TTL expiry, and per-team isolation. |
| M5 Guardrails | Implemented and verified: blocked topics (400 `policy_violation` verified live), PII redaction (phone, email, Aadhaar, PAN redacted before provider and in traces), and JSON-schema validation with one repair retry. |
| M6 Prompt registry and evals | Implemented: versioned prompts, datasets, two-model comparisons (including two Sarvam models), and immediate promotion without redeploy. Verified in public demo and automated tests. |
| M7 Observability | Implemented: asynchronous traces, dashboard, and live read-only judge login. Dropped-trace and latency optimizations are included; see [docs/performance-improvement.md](docs/performance-improvement.md). |
| M8 Reference agent | Implemented refund agent with eligible (`1001`) and ineligible (`9999`) scenarios exposed safely via `POST /api/eval/demo/refund` and traces in `GET /api/eval/demo/dashboard`. |
| G1 Admin UI | Implemented with private admin login and live read-only `judge` login. |
| G2 Load test | Implemented and optimized: median tool-stream gateway overhead p95 is **47.34 ms** (best **34.76 ms**, target < 50 ms) with **0 / 1,000** dropped traces and real **FastEmbed** cache lookups. See [docs/performance-improvement.md](docs/performance-improvement.md). |
| G3 Shadow traffic | Implemented; disabled by default to avoid extra model calls. |
| Bonus: MCP | Implemented over both stdio (`python -m mcp_spend`) and authenticated HTTPS (`POST /api/eval/mcp` on the Vercel URL; `POST /mcp` and `POST /api/eval/mcp` directly on Render) with `top_spend`, accessible to the read-only `judge` login. |
| Bonus: A/B routing | Not implemented. |
| Bonus: Hindi PII detection | Not implemented. |

## Test logins

### Read-only judge login for the public deployment

This is a **public test login intended for publication**. It is separate from the private administrator and verification credentials.

1. Open [Tomato Admin](https://tomato-ai-platform-one.vercel.app/admin) or [Tomato Dashboard](https://tomato-ai-platform-one.vercel.app/dashboard).
2. When the browser asks you to sign in, enter:
   - **Username:** `judge`
   - **Password:** `tomato-public-judge-view`
3. Use the links at the top of the pages to move between teams, [prompts and evaluations](https://tomato-ai-platform-one.vercel.app/admin/prompts), and the dashboard.

The first request may take about a minute if the Render service is asleep. If the browser automatically uses a different saved login, open a private or incognito window and sign in again.

Judges see the actual teams, budget limits, rate limits, routing policies, shadow models, blocked topics, and shadow comparison metrics. They can also view prompt versions and their status, previous evaluation run summaries, and the actual dashboard with latency, error rates, cache hit rates, spending by team, and recent request metadata.

The server enforces read-only access. This login cannot create teams or API keys, change budgets, policies, or topics, create or promote prompts, send chat requests, run evaluations, or run refunds. Such requests return HTTP 403. The judge views do not show API keys, key hashes, provider credentials, or administrator credentials. Recognizable secrets and personal data are redacted, and all conversation content in dashboard traces is hidden. Evaluation datasets and individual evaluation answers are not shown.

For interactive testing without changing shared data, use the separate [public demo](https://tomato-ai-platform-one.vercel.app/api/eval/demo) in a private window without signing in as judge.

### Step-by-step guide for judges

There are separate ways to view and test Tomato:

| Access | Credentials | What it allows |
| --- | --- | --- |
| Read-only browser view | Username `judge`, password `tomato-public-judge-view` | View the actual Admin pages and dashboard. Cannot send requests or change data. |
| Isolated public demo | A temporary `DEMO_KEY` created below | Run chat, streaming, tools, simulated fallback, PII redaction, prompts, evaluations, and refunds using mock models. |
| Public test team | A temporary `TOMATO_TEST_KEY` created below | Test the normal gateway with real providers, plus budgets, rate limits, and blocked topics. |
| Your own local installation | Credentials generated in your local `.env` | Full administrator access to your own copy. |

Use synthetic data only. Do not send the read-only browser credentials with the interactive API requests below; the server will reject them. Run the commands in Bash with `curl` and Python 3.

#### 1. Check the service and view Admin and the dashboard

```bash
export BASE_URL=https://tomato-ai-platform-one.vercel.app
curl --fail --silent --show-error "$BASE_URL/healthz"
curl --fail --silent --show-error "$BASE_URL/api/eval/providers"
```

Open [https://tomato-ai-platform-one.vercel.app/admin](https://tomato-ai-platform-one.vercel.app/admin), enter username `judge` and password `tomato-public-judge-view`, and click a team to see its budget and routing policy. Open **Prompts and evaluations** to inspect prompt versions and evaluation results. Then open [https://tomato-ai-platform-one.vercel.app/dashboard](https://tomato-ai-platform-one.vercel.app/dashboard). Add `?hours=168` to that URL to view up to seven days.

To confirm that the browser login is read-only, run:

```bash
curl --silent --show-error -o /dev/null -w '%{http_code}\n' \
  -u judge:tomato-public-judge-view \
  -X POST "$BASE_URL/admin/teams" \
  -H 'Content-Type: application/json' -d '{}'
```

The expected result is `403`, and no team is created.

#### 2. Create an isolated demo team and key

You can open [the public demo](https://tomato-ai-platform-one.vercel.app/api/eval/demo) without logging in. For the command-line walkthrough, create one demo session and reuse it:

```bash
DEMO_JSON=$(curl --fail --silent --show-error -X POST "$BASE_URL/api/eval/demo" \
  -H 'Content-Type: application/json' -d '{}')
export DEMO_KEY=$(printf '%s' "$DEMO_JSON" | python3 -c 'import json,sys; print(json.load(sys.stdin)["api_key"])')
export DEMO_PROMPT=$(printf '%s' "$DEMO_JSON" | python3 -c 'import json,sys; print(json.load(sys.stdin)["prompt"])')
unset DEMO_JSON

demo_chat() {
  curl --silent --show-error -i "$BASE_URL/v1/chat/completions" \
    -H "Authorization: Bearer $DEMO_KEY" \
    -H 'Content-Type: application/json' "$@"
}

demo_api() {
  local method="$1" action="$2"
  if [ "$method" = GET ]; then
    curl --fail --silent --show-error "$BASE_URL/api/eval/demo/$action" \
      -H "Authorization: Bearer $DEMO_KEY"
  else
    curl --fail --silent --show-error -X "$method" "$BASE_URL/api/eval/demo/$action" \
      -H "Authorization: Bearer $DEMO_KEY" \
      -H 'Content-Type: application/json' -d "$3"
  fi
}
```

Creating the session creates its own team and returns that team's API key once. The key expires after 24 hours. Keep it private. If you receive HTTP 429 while creating a session, wait and retry later; demo creation is limited globally. Refresh Admin as `judge` to see the new team whose name starts with `demo-`.

#### 3. Test chat, semantic cache, streaming, and tool calls

```bash
# Chat
demo_chat -d '{"model":"auto","messages":[{"role":"user","content":"Hello Tomato, what is an LLM gateway?"}]}'

# Repeat the identical request to test the semantic cache
demo_chat -d '{"model":"auto","messages":[{"role":"user","content":"Hello Tomato, what is an LLM gateway?"}]}'

# Streaming: server-sent events ending with data: [DONE]
curl --fail --silent --show-error -N "$BASE_URL/v1/chat/completions" \
  -H "Authorization: Bearer $DEMO_KEY" \
  -H 'Content-Type: application/json' \
  -d '{"model":"auto","stream":true,"messages":[{"role":"user","content":"Stream a greeting"}]}'

# Tool call
demo_chat -d '{"model":"auto","messages":[{"role":"user","content":"What is the weather in Mumbai?"}],"tools":[{"type":"function","function":{"name":"get_weather","description":"Get the weather","parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}}]}'
```

Successful demo responses include `X-Tomato-Provider-Mode: mock`. The tool response contains `choices[0].message.tool_calls`; the gateway returns the call for the client to execute. Wait a moment and retrieve `demo_api GET dashboard` as shown in step 7 to see cache hits. Cache entries are isolated by team.

#### 4. Test simulated fallback

```bash
demo_chat -H 'X-Tomato-Chaos: fail-provider=xai' \
  -d '{"model":"grok-4.7","messages":[{"role":"user","content":"Test fallback with a unique request"}]}'
```

This asks for an xAI model while simulating an xAI failure. Expect HTTP 200 from another mock provider. Check the returned `model` and the demo dashboard trace, including `provider` and `fallback_from`. This demonstrates fallback with mock providers; it does not verify two live providers.

#### 5. Test prompts and evaluations

```bash
# View the demo team's prompt
demo_api GET prompt

# Create a draft version, then promote version 2
demo_api POST prompt/versions '{"template":"Explain in simple terms: {{word}}"}'
demo_api POST prompt/promote '{"version":2}'

# Use the active prompt
demo_chat -d "{\"model\":\"auto\",\"messages\":[{\"role\":\"user\",\"content\":\"Hello\"}],\"prompt\":{\"name\":\"$DEMO_PROMPT\",\"version\":\"active\",\"variables\":{\"word\":\"pong\"}}}"

# Queue an evaluation comparing versions 1 and 2
demo_api POST evals '{}'
sleep 3
demo_api GET evals
```

If the evaluation is still `pending` or `running`, repeat `demo_api GET evals`. A completed run has status `done` and a `comparison` with accuracy, latency, and cost. Refresh [Prompts and evaluations](https://tomato-ai-platform-one.vercel.app/admin/prompts) as `judge` to see the same records. Shared prompt and evaluation management endpoints still require private credentials; the demo only changes its own prompt.

#### 6. Test personal data redaction and structured output

```bash
demo_chat -d '{"model":"auto","messages":[{"role":"user","content":"Contact alice@example.com or 9876543210"}]}'

demo_chat -d '{"model":"grok-4.7","messages":[{"role":"user","content":"SCHEMA_BAD please"}],"response_format":{"type":"json_schema","json_schema":{"name":"decision","schema":{"type":"object","properties":{"decision":{"type":"string"}},"required":["decision"],"additionalProperties":false}}}}'
```

The first request uses synthetic personal data. Its demo dashboard trace should show a positive `pii_redactions` count. The second exercises JSON-schema validation and repair with the mock provider; expect the message content to be valid JSON containing `decision`.

#### 7. Test the refund agent and view traces

```bash
demo_api POST refund '{}'
sleep 2
demo_api GET dashboard
```

The refund agent returns a decision for the demo session's own synthetic order. It does not issue a real payment. The demo dashboard returns only that session's requests, errors, cache hits, spending, latency, and recent traces. Traces are written asynchronously, so retry the dashboard request if a trace has not appeared yet. You can also refresh the [main dashboard](https://tomato-ai-platform-one.vercel.app/dashboard) while signed in as `judge`.

#### 8. Create a normal test team and test budgets, rate limits, and blocked topics

These commands use the public test endpoint and do not use the read-only browser login. Team creation is rate-limited.

```bash
create_test_team() {
  curl --fail --silent --show-error -X POST "$BASE_URL/api/eval/team" \
    -H 'Content-Type: application/json' -d "$1" |
    python3 -c 'import json,sys; print(json.load(sys.stdin)["api_key"])'
}

export TOMATO_TEST_KEY=$(create_test_team '{"rpm":60,"budget_inr":10,"blocked_topics":["gambling"]}')
export TOMATO_ZERO_KEY=$(create_test_team '{"rpm":10,"budget_inr":0}')
export TOMATO_RATE_KEY=$(create_test_team '{"rpm":0,"budget_inr":10}')

test_chat() {
  local key="$1" content="$2"
  python3 -c 'import json,sys; print(json.dumps({"model":"auto","messages":[{"role":"user","content":sys.argv[1]}]}))' "$content" |
    curl --silent --show-error -i "$BASE_URL/v1/chat/completions" \
      -H "Authorization: Bearer $key" \
      -H 'Content-Type: application/json' --data-binary @-
}

# Blocked topic: expected HTTP 400, policy_violation
test_chat "$TOMATO_TEST_KEY" "Tell me about gambling"

# Normal request: uses a live provider
test_chat "$TOMATO_TEST_KEY" "Hello from a judge test team"

# Zero budget: expected HTTP 429, budget_exceeded, when a provider is configured
test_chat "$TOMATO_ZERO_KEY" "Test the budget limit"

# Zero requests per minute: expected HTTP 429 when a provider is configured
test_chat "$TOMATO_RATE_KEY" "Test the rate limit"
```

#### Live Sarvam test commands and repeatable verifier

When testing against Sarvam, pass `max_tokens: 2048` and disable reasoning for these short requests. Use `reasoning_effort: null` for `sarvam-105b` and `reasoning_effort: "none"` for the DeepSeek model. The commands allow up to 120 seconds for a response:

```bash
# Live Sarvam chat
curl --max-time 120 --fail --silent --show-error "$BASE_URL/v1/chat/completions"   -H "Authorization: Bearer $TOMATO_TEST_KEY" -H 'Content-Type: application/json'   -d '{"model":"sarvam-105b","max_tokens":2048,"reasoning_effort":null,"messages":[{"role":"user","content":"Reply with two words: Hello Tomato."}]}'

# Live Sarvam SSE streaming
curl --max-time 120 --fail --silent --show-error -N "$BASE_URL/v1/chat/completions"   -H "Authorization: Bearer $TOMATO_TEST_KEY" -H 'Content-Type: application/json'   -d '{"model":"sarvam-105b","stream":true,"max_tokens":2048,"reasoning_effort":null,"messages":[{"role":"user","content":"Say hi"}]}'

# Live Sarvam tool call
curl --max-time 120 --fail --silent --show-error "$BASE_URL/v1/chat/completions"   -H "Authorization: Bearer $TOMATO_TEST_KEY" -H 'Content-Type: application/json'   -d '{"model":"sarvam-105b","max_tokens":2048,"reasoning_effort":null,"messages":[{"role":"user","content":"Call get_weather for Mumbai"}],"tools":[{"type":"function","function":{"name":"get_weather","description":"Get weather","parameters":{"type":"object","properties":{"city":{"type":"string"}},"required":["city"]}}}]}'

# Live second Sarvam model (for multi-model comparison)
curl --max-time 120 --fail --silent --show-error "$BASE_URL/v1/chat/completions"   -H "Authorization: Bearer $TOMATO_TEST_KEY" -H 'Content-Type: application/json'   -d '{"model":"deepseekv4.1-flash-1017-interactive","max_tokens":2048,"reasoning_effort":"none","messages":[{"role":"user","content":"Reply with OK"}]}'

# Demo eligible & ineligible refund scenarios
demo_api POST refund '{"scenario":"eligible"}'
demo_api POST refund '{"scenario":"ineligible"}'

# Repeatable verification script (public zero-cost checks, or --mode live for minimal Sarvam calls)
python3 -m scripts.verify_live --base-url "$BASE_URL" --mode public
python3 -m scripts.verify_live --base-url "$BASE_URL" --mode live

# Repeat only live chat and tool calling to limit model usage
python3 -m scripts.verify_live --base-url "$BASE_URL" --mode live --only chat tools
```

Live requests consume the team's budget.

The public test endpoint returns only the new team's API key. Creating additional keys for an existing team, changing budgets, and changing routing policies require administrator access. To test those operations, run your own local installation.

#### 9. Run an independent local installation

Follow the [Quick start](#quick-start), choosing either Docker Compose or the native launcher. In a fresh checkout, the main commands are:

```bash
git clone --branch main https://github.com/jonsnow14/Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on.git
cd Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on
python3 scripts/init_local_env.py

# Docker Compose
docker compose up --build --wait
export BASE_URL=http://localhost
```

For the native alternative, install the prerequisites listed in Quick start and run `uv sync --frozen`, then `uv run --frozen python -m scripts.local_native`. In a second terminal, set `export BASE_URL=http://localhost:8080`.

Open `$BASE_URL/admin` and sign in as `judge` with `tomato-public-judge-view` for the read-only view. In a separate private browser window, sign in as `admin` with the `TOMATO_ADMIN_TOKEN` from your own local `.env` to create teams and additional keys, change budgets and routing policies, and promote prompts. Follow [Quick start steps 3–8](#3-check-startup-and-load-your-tokens) to load your local tokens and test the full API with your private local verification token. Start a new terminal before switching between the public and local installations.

### Configure the judge login locally

Run `python3 scripts/init_local_env.py` and start the application as described in [Quick start](#quick-start). The initializer writes the following setting to `.env`:

```dotenv
TOMATO_JUDGE_VIEW_PASSWORD=tomato-public-judge-view
```

- Docker Compose: open [http://localhost/admin](http://localhost/admin) or [http://localhost/dashboard](http://localhost/dashboard), adjusting the port if you changed `HTTP_PORT`.
- Native launcher: open [http://localhost:8080/admin](http://localhost:8080/admin) or [http://localhost:8080/dashboard](http://localhost:8080/dashboard), adjusting the port if you passed `--port`.
- Sign in with username `judge` and the value of `TOMATO_JUDGE_VIEW_PASSWORD` from your `.env`.

If you already have an older `.env` without this setting, rebuild and restart Docker Compose with `docker compose up -d --build`, or restart the native launcher. Both use the default public read-only password when the setting is absent. To disable it, set `TOMATO_JUDGE_VIEW_PASSWORD=` with an empty value and restart. Docker Compose passes this setting to the control, gateway, and agent services.

### Other local and private logins

**Your own local or cloud installation:** generate your own credentials with the setup instructions above. For a local installation, `python3 scripts/init_local_env.py` creates them in `.env`. Use username `admin` and your admin token to open `/admin` or `/dashboard`.

**Existing public deployment:**

- Create a temporary team and API key with `POST https://tomato-ai-platform-one.vercel.app/api/eval/team` and JSON body `{}`. Use the returned key as `Authorization: Bearer <key>` for live chat requests. Team creation is rate-limited.
- When `TOMATO_PUBLIC_DEMO=1` is enabled, open [the public demo](https://tomato-ai-platform-one.vercel.app/api/eval/demo) and create an isolated demo session without credentials from the owner. The demo always uses the mock provider.
- Full administration remains private. The owner uses username `admin` and the value of `TOMATO_ADMIN_TOKEN` stored in Render's environment settings.
- For unrestricted judge verification, send `X-Tomato-Judge-Token` with the value of `TOMATO_JUDGE_TOKEN` from Render. This gives access to shared prompts, evaluation management, the global dashboard, and the refund agent, and uses the private deterministic mock for model calls.
- Only the dedicated read-only judge password is published here. The administrator password and the private verification token are never published. If full access is needed, the project owner must share those credentials through a private channel approved for the contest.

### Public demo API

```bash
DEMO_BASE=https://tomato-ai-platform-one.vercel.app
DEMO_KEY=$(curl --fail --silent --show-error -X POST "$DEMO_BASE/api/eval/demo" \
  -H 'Content-Type: application/json' -d '{}' | python3 -c 'import json,sys; print(json.load(sys.stdin)["api_key"])')

curl --fail --silent --show-error "$DEMO_BASE/v1/chat/completions" \
  -H "Authorization: Bearer $DEMO_KEY" -H 'Content-Type: application/json' \
  -d '{"model":"auto","messages":[{"role":"user","content":"Hello demo"}]}'

curl --fail --silent --show-error "$DEMO_BASE/api/eval/demo/dashboard" \
  -H "Authorization: Bearer $DEMO_KEY"
```

Each demo key belongs to one isolated team and expires after 24 hours. It always uses mock responses, labeled `X-Tomato-Provider-Mode: mock`, and never calls a live provider. It cannot access administration or the shared dashboard, prompts, or evaluations.

| Request | Purpose |
| --- | --- |
| `POST /api/eval/demo` | Create a demo session and return its key, prompt name, and expiry. |
| `POST /v1/chat/completions` | Chat, streaming, tools, and fallback using the demo bearer key. |
| `GET /api/eval/demo/prompt` | Read this session's prompt. |
| `POST /api/eval/demo/prompt/versions` | Add a version with `{"template":"Answer: {{word}}"}`. |
| `POST /api/eval/demo/prompt/promote` | Promote a version with `{"version":2}`. |
| `POST /api/eval/demo/evals` | Queue a comparison of prompt versions 1 and 2 across two models. |
| `GET /api/eval/demo/evals` | Read this session's evaluation results. |
| `POST /api/eval/demo/refund` | Run the refund agent against this session's own synthetic order. |
| `GET /api/eval/demo/dashboard` | Read this session's traces and metrics. |

The public demo allows three new sessions per minute and 40 per day across the deployment. Each session allows 100 requests, two evaluations, and three refunds. Requests are also subject to global demo limits. Expired demo data is removed when later demo sessions are created. Set `TOMATO_PUBLIC_DEMO=0` and redeploy to disable it.

## AI usage log

| Work | Performed by |
| --- | --- |
| Code generation and implementation | AI |
| Architecture, roadmap, and engineering logic design | Human |
| Testing and deployment | Human |

## Project submission checklist

Based on [docs/contest-description.md](docs/contest-description.md). Status as of 27 December 2026. The contest portal deadline recorded during review was **27 December 2026, 23:59 IST**; another AccioJob rules page listed 26 December, so confirm the deadline on the portal.

- [x] **Public GitHub repository:** the repository is public and accessible without signing in.
- [x] **Default branch:** `main` is the production and default branch. The implementation from `dev` has been merged into `main`.
- [x] **Development history:** Git contains commits from 22 through 27 December 2026.
- [x] **Secret scan:** a pattern scan of the working tree and Git history found no real provider keys or cloud credentials. Remaining matches were local development values, test fixtures, or dependency lockfile hashes. This scan was completed before the repository was made public.
- [x] **Live HTTPS link:** [https://tomato-ai-platform-one.vercel.app/](https://tomato-ai-platform-one.vercel.app/) and its `/healthz` endpoint respond without login.
- [x] **Live model providers:** two providers, Sarvam (`SARVAM_API_KEY`) and Google Gemini (`GEMINI_API_KEY`), are live and verified through the public Vercel URL, including chat, SSE streaming, tool calls, and streaming tool calls.
- [x] **End-to-end verification script:** `scripts/verify_live.py` verifies health, judge login, budgets (429), RPM (429), blocked topics (400), live Sarvam chat/streaming/tools/PII, demo prompts/evals/refunds, and authenticated HTTPS MCP. Re-run `--mode live` after deploying this branch.
- [x] **Judge access:** the [read-only judge login](#test-logins) (`judge` / `tomato-public-judge-view`) is live and verified on `/admin`, `/admin/prompts`, and `/dashboard`, with write attempts returning HTTP 403 and the isolated public demo enabled.
- [x] **README setup and configuration:** includes setup instructions and [.env.example](.env.example).
- [x] **README feature status and test logins:** updated above with live Sarvam commands, MCP HTTPS commands, and dedicated read-only judge login.
- [x] **AI usage log:** updated above with all known AI assistance recorded honestly.
- [x] **Architecture document:** root [ARCHITECTURE.md](ARCHITECTURE.md) added with system diagram, data model, and explicit trade-offs reflecting the Render + Vercel + Neon + Upstash deployment, alongside detailed [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).
- [x] **API contract:** implements `POST /v1/chat/completions`, `POST /api/eval/team`, `GET /api/eval/providers`, `X-Tomato-Chaos`, and bonus authenticated HTTPS MCP (`POST /api/eval/mcp` on the Vercel URL; `POST /mcp` and `POST /api/eval/mcp` directly on Render).
- [x] **Load-test target:** G2 optimizations are included. Median gateway overhead p95 is 47.34 ms with 0 / 1,000 dropped traces, but not every trial was under 50 ms. See [docs/performance-improvement.md](docs/performance-improvement.md).
- [ ] **Submission form:** submit the repository URL, live URL, and a summary of up to 600 characters describing what was built, how it was built, and next steps. Check the signed-in contest brief for any client change request first.
- [ ] **AI walkthrough:** after submission, complete the proctored walkthrough within the time given by the portal.
