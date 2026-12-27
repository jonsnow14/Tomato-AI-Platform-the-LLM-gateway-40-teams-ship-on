# Tomato AI Platform

Internal LLM gateway for Tomato's product teams. One OpenAI-compatible API in front of xAI, Groq, Sarvam, and OpenAI.

**Live deployment:** [https://tomato-ai-platform-one.vercel.app/](https://tomato-ai-platform-one.vercel.app/) · [Health check](https://tomato-ai-platform-one.vercel.app/healthz)

As of 27 December 2026, the deployment serves health checks and creates teams, and its database and Redis storage are connected. No live model-provider key is configured on Render yet, so normal chat requests currently return HTTP 503.

## Table of contents

1. [How to clone the repo](#how-to-clone-the-repo)
2. [Problem statement](#problem-statement)
3. [Solution approach](#solution-approach)
4. [Run](#run)
5. [Feature status](#feature-status)
6. [Test logins](#test-logins)
7. [AI usage log](#ai-usage-log)
8. [Project submission checklist](#project-submission-checklist)

## How to clone the repo

```bash
git clone --branch dev https://github.com/jonsnow14/Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on.git
cd Tomato-AI-Platform-the-LLM-gateway-40-teams-ship-on
```

The design docs are in `docs/`:

- [Roadmap](docs/roadmap.md) — build order, phases, and the judge contract
- [Architecture](docs/ARCHITECTURE.md) — services, data flow, and diagrams

The implementation is currently on the `dev` branch. The repository's default `main` branch has not yet been updated with this implementation.

## Problem statement

Tomato has 40 product teams calling LLM providers directly. Spend is hard to predict. One provider outage took customer support down for three hours. Nobody can say which prompt version is live, and customer phone numbers land in vendor logs.

The platform has to give every team one API: streaming chat and tool calls, routing with fallback, budgets, a semantic cache, PII guardrails, a prompt registry with evals, and a trace for every request. A refund agent has to run on that API and never hold a vendor key.

The full brief is in [docs/contest-description.md](docs/contest-description.md).

## Solution approach

Teams call `POST /v1/chat/completions` with a team bearer key. Vercel is the public front door for the current deployment. In the alternative Docker Compose deployment, Caddy is the only public listener. The gateway routes by a team policy (`cheapest`, `fastest`, or `best_quality`), retries the chosen provider, then falls back to the next one with a model id that provider actually lists. A circuit breaker in Redis stops a dead vendor from being called on every request. A chaos header forces that path for one call so the outage behaviour can be tested.

Redis holds API-key snapshots, the per-key rate limit, team budgets, and in-flight holds. Postgres holds teams, prompts, traces, and the semantic cache. A trace worker writes those rows after the response, so a slow database cannot stall a completion. Guardrails redact phone, email, Aadhaar, and PAN before the vendor call and before anything is logged. The refund agent keeps a request-scoped map from a placeholder such as `[PHONE_1]` back to the raw value, and it uses that map only when it runs `search_orders`.

The build schedule and the exact judge contract are in the [roadmap](docs/roadmap.md). Service boundaries, the hot path, the data model, and the diagrams are in the [architecture](docs/ARCHITECTURE.md).

## Run

### Render deployment without a payment card

The chosen public deployment uses one **Render Free** web service, **Neon Free** Postgres 16 with pgvector, **Upstash Free** Redis, and **Vercel Hobby**. The VM instructions below remain available for the alternative Docker Compose deployment. The current public URL is [https://tomato-ai-platform-one.vercel.app/](https://tomato-ai-platform-one.vercel.app/), which forwards requests to the Render service at [https://tomato-ai-platform-m23m.onrender.com](https://tomato-ai-platform-m23m.onrender.com). Render, Neon, and Upstash are in Singapore. Render's `PUBLIC_ORIGIN` is set to the Vercel URL, and automatic deployment from Git is disabled, so later code changes require a manual Render deployment.

`render.yaml` defines one free web service built from `Dockerfile.render`. A single process serves the gateway, control plane, and authenticated refund agent, and runs the trace worker and eval runner. It listens on the `PORT` supplied by Render. FastEmbed is retained. Workers process existing work at startup and wake when new traces or evaluations arrive; they do not poll the databases while idle.

1. Create a Neon Free Postgres 16 project in Singapore. Copy its direct connection string, including `sslmode=require`, for `DATABASE_URL`. The existing project for this deployment is `tomato-ai-platform`.
2. Create an Upstash Free Redis database in Singapore. Copy the TLS `rediss://...` URL for `REDIS_URL`. Do not use the REST URL.
3. In Render, create a Blueprint from the repository's `render.yaml`, or create a Free Docker web service in Singapore with Dockerfile path `./Dockerfile.render` and health check `/healthz`. Use only the Free plan and do not attach a payment method.
4. Set `DATABASE_URL`, `REDIS_URL`, and `GROQ_API_KEY` in Render. Use only a Groq free-plan key. Set `PUBLIC_ORIGIN` initially to a placeholder HTTPS URL and update it after creating Vercel. The Blueprint generates `TOMATO_ADMIN_TOKEN` and `TOMATO_JUDGE_TOKEN`. For a manually created service, generate two different strong tokens and also set `TOMATO_REQUIRE_ADMIN=1` and `TOMATO_EVAL_HOOKS=1`.
5. Check `https://<render-service>.onrender.com/healthz`. Generate the Vercel configuration:

   ```bash
   python3 scripts/vercel_config.py --origin https://<render-service>.onrender.com
   ```

6. Deploy `deploy/vercel` as a Vercel Hobby project with that root directory. Disable Deployment Protection for the production URL. Set `PUBLIC_ORIGIN` on Render to the stable production Vercel URL and redeploy.
7. Run the judge checks with the Vercel URL and `TOMATO_JUDGE_TOKEN`. Verify a normal chat request separately without that token to confirm live Groq responses.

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
| `TOMATO_TEAM_CREATE_PER_MINUTE`, `TOMATO_TEAM_CREATE_PER_DAY` | Global limits for unauthenticated team creation on a protected deployment. Defaults are 20 and 200. |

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

For a protected deployment, export `TOMATO_JUDGE_TOKEN` in the shell running the checks before running this command. Do not put the token directly in a saved shell command or commit it. Requests with `X-Tomato-Judge-Token` use the private deterministic mock and return `X-Tomato-Provider-Mode: mock`. Evaluation runs created with that token use the same mock and do not change live routing quality ranks. Normal requests continue to use the configured live providers. Invalid verification tokens are rejected. The expired-hold check runs only locally because it changes the gateway clock and provider settings in process.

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

### Administration and the private refund agent

On a public VM, the control plane requires authentication for `/admin`, `/dashboard`, prompts, and evaluation management. In a browser, sign in with username `admin` and the value of `TOMATO_ADMIN_TOKEN` as the password. API clients can send that value in `X-Tomato-Admin-Token`. The verification token can access prompts, evaluation management, and the dashboard, but not `/admin`.

Health checks and provider discovery remain public. `POST /api/eval/team` remains available without credentials when `TOMATO_EVAL_HOOKS=1`, subject to the global rate limits above. The limiter returns 429 when a limit is exceeded and 503 if Redis is unavailable. The VM refuses to start the public services without an admin token or with the default database password.

The refund agent is private. To request a decision, connect to the VM over SSH and run this from the repository directory:

```bash
docker compose exec -T agent python -c 'import json, urllib.request; r = urllib.request.Request("http://127.0.0.1:8090/refund", data=json.dumps({"message": "Please refund order 1001"}).encode(), headers={"Content-Type": "application/json"}); print(urllib.request.urlopen(r, timeout=60).read().decode())'
```

### Backups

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

- Tool-stream gateway overhead p95: **980.69 ms** (target: under 50 ms; this run missed the target).
- Cache-eligible lookup p95: **15.02 ms** (50 lookups using the offline hash embedder, because FastEmbed weights were not available locally; no 50 ms target).

### Admin, shadow, and MCP

Open `/admin` on the control plane to create teams and API keys, set budgets and routing policies, set blocked topics, and promote prompts. Set a team's shadow model in its policy form. The team page shows recent shadow comparisons beside the primary request.

Start the spend MCP server over stdio with `DATABASE_URL` set:

```bash
uv run python -m mcp_spend
```

Its `top_spend` tool accepts a UTC day as `YYYY-MM-DD`, or `yesterday`.

## Feature status

"Implemented" means the code exists in this repository. The full local test suite passed 171 tests during preparation of the Render deployment. Live checks below refer to the public Vercel URL on 27 December 2026.

| Requirement | Status |
| --- | --- |
| M1 Gateway | Implemented: chat completions, SSE streaming, tool calls, and per-team keys. Live team creation works. Live chat returns 503 until a provider key is added. At least two real providers are required. |
| M2 Routing and resilience | Implemented: routing policies, retries, fallback, circuit breaker, and `X-Tomato-Chaos`. Live fallback between two real providers is not verified. |
| M3 Budgets and rate limits | Implemented: token and rupee budgets, per-key request limits, and usage accounting. Not yet verified with live model traffic. |
| M4 Semantic cache | Implemented with FastEmbed and pgvector, team isolation, configurable threshold and TTL. Not yet verified on the public deployment. |
| M5 Guardrails | Implemented: PII redaction, blocked topics, and JSON-schema validation with one repair retry. Not yet verified on the public deployment. |
| M6 Prompt registry and evals | Implemented: versioned prompts, datasets, comparison runs, and promotion. Verified locally in the combined service; not yet verified publicly. |
| M7 Observability | Implemented: asynchronous traces and dashboard. A public chat request without a configured provider stored an error trace in Neon. |
| M8 Reference agent | Implemented refund agent. Public endpoint requires authentication. Verified locally with a mock provider; not yet verified publicly. |
| G1 Admin UI | Implemented and protected by authentication. |
| G2 Load test | Implemented; recorded gateway overhead p95 was 980.69 ms, missing the target of under 50 ms. Optimization is deferred. |
| G3 Shadow traffic | Implemented; disabled by default to avoid extra model calls. |
| Bonus: MCP | Implemented as a private stdio server with `top_spend`. Not exposed by the public deployment. |
| Bonus: A/B routing | Not implemented. |
| Bonus: Hindi PII detection | Not implemented. |

## Test logins

- Create a temporary team and API key with `POST https://tomato-ai-platform-one.vercel.app/api/eval/team` and JSON body `{}`. Use the returned key as `Authorization: Bearer <key>` for chat requests. Team creation is rate-limited.
- For the browser admin page, use username `admin` and the value of `TOMATO_ADMIN_TOKEN` stored in Render's environment settings.
- For judge verification, send `X-Tomato-Judge-Token` with the value of `TOMATO_JUDGE_TOKEN` from Render. This gives access to prompts, evaluations, the dashboard, and the refund agent, and uses the private deterministic mock for model calls.
- No passwords or tokens are published here. The project owner must share judge access through a private channel approved for the contest.

## AI usage log

| Work | Performed by |
| --- | --- |
| Code generation and implementation | AI |
| Architecture, roadmap, and engineering logic design | Human |
| Testing and deployment | Human |

## Project submission checklist

Based on [docs/contest-description.md](docs/contest-description.md). Status as of 27 December 2026. The contest portal deadline recorded during review was **27 December 2026, 23:59 IST**; another AccioJob rules page listed 26 December, so confirm the deadline on the portal.

- [ ] **Public GitHub repository:** the repository is currently not accessible anonymously. Make it public only after reviewing the secret scan.
- [ ] **Default branch:** the implementation is on `dev`; `main` is still the default and contains only the initial README. Update `main` or change the default branch so judges see the project.
- [x] **Development history:** Git contains commits from 22 through 27 December 2026.
- [x] **Secret scan:** a pattern scan of the working tree and Git history found no real provider keys or cloud credentials. Remaining matches were local development values, test fixtures, or dependency lockfile hashes. Recheck before making the repository public.
- [x] **Live HTTPS link:** [https://tomato-ai-platform-one.vercel.app/](https://tomato-ai-platform-one.vercel.app/) and its `/healthz` endpoint respond without login.
- [ ] **Live model providers:** add keys for at least two real providers that cannot incur charges, then redeploy Render. The planned zero-cost setup currently specifies only Groq.
- [ ] **End-to-end live verification:** verify chat, streaming, tools, fallback, cache, guardrails, evaluations, dashboard, and refunds through the public URL.
- [ ] **Judge access:** provide judges with the verification credentials privately.
- [x] **README setup and configuration:** includes setup instructions and [.env.example](.env.example).
- [x] **README feature status and test logins:** included above without publishing credentials.
- [ ] **AI usage log:** started above; complete the record for earlier development.
- [ ] **Architecture document:** [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) contains diagrams and the data model. Review it to collect the trade-offs and reflect the current Render deployment; optionally add a copy at the repository root.
- [x] **API contract:** the code implements `POST /v1/chat/completions`, `POST /api/eval/team`, `GET /api/eval/providers`, and `X-Tomato-Chaos`.
- [ ] **Load-test target:** G2 remains above the 50 ms p95 target.
- [ ] **Submission form:** submit the repository URL, live URL, and a summary of up to 600 characters describing what was built, how it was built, and next steps. Check the signed-in contest brief for any client change request first.
- [ ] **AI walkthrough:** after submission, complete the proctored walkthrough within the time given by the portal.
