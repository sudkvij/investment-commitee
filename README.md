# Investment Committee — Multi-Agent Trading Backend

Source code for a chapter of the book *Building AI Agents in Finance*, now packaged as a
deployable backend service. Two [LangGraph](https://langchain-ai.github.io/langgraph/)
architectures compose into one pipeline:

1. **Hierarchical Investment Committee**: four specialist analysts (fundamentals,
   technicals, sentiment, macro) run in parallel. A Portfolio Manager synthesises a thesis,
   and a Risk Officer applies hard rules plus an LLM check.
2. **Adversarial Debate**: Bull / Bear / Devil's Advocate / Judge stress-test the
   committee's verdict. The Bull and Bear deliberately run on **different model families**.

> Not investment advice. The backtest is a *framework* backtest, not a research-grade one
> (see [Backtests](#backtests)).

## Architecture

```
            ┌────────────┐  POST /v1/.../runs                       ┌───────────┐
 client ───►│  FastAPI   │── INSERT run + job_queue row (1 txn) ──► │           │
   ▲        │  (ic serve)│                                          │           │
   │ SSE    └─────┬──────┘◄── LISTEN ic_job_events ──────────────── │ PostgreSQL│
   └──────────────┘    reads job_events                             │ (all      │
                                                                    │  state)   │
            ┌────────────┐◄── LISTEN ic_jobs / SKIP LOCKED claim ── │           │
            │ worker(s)  │── events + NOTIFY, results, heartbeats ─►│           │
            └────────────┘   LangGraph committee / debate           └───────────┘
```

**PostgreSQL is the only stateful dependency.** It holds:

| State | Table | How |
|---|---|---|
| Runs, backtests, results, token usage | `runs`, `backtests` | JSONB columns |
| Progress log (drives SSE) | `job_events` | append-only; `NOTIFY ic_job_events` per row |
| Job queue | `job_queue` | inserted in the same transaction as the run; claimed with `FOR UPDATE SKIP LOCKED`; `NOTIFY ic_jobs` wakes idle workers |
| Worker liveness | `job_queue.heartbeat_at` | a job whose worker stops heartbeating for `WORKER_STALE_AFTER_S` is marked failed |
| Market-data cache | `market_cache` | `UNLOGGED`, TTL per data type |
| Rate-limit counters | `rate_limits` | `UNLOGGED`, fixed window per API key; holds across replicas |

* **Runs are asynchronous.** A POST returns `202` with a run id. Poll `GET /v1/runs/{id}`
  or stream `GET /v1/runs/{id}/events` (Server-Sent Events, one event per finished
  agent, resumable with `Last-Event-ID`).
* **Jobs survive restarts.** A queued job waits in `job_queue` until some worker takes it.
  A job that was *running* when its process died is marked failed, never retried: a retry
  would re-bill every LLM call, so the client resubmits.
* **One process or many, same code.** By default the API also executes jobs
  (`RUN_WORKER_IN_API=true`). For scale, set it to `false` and run any number of
  `ic worker` processes.
* NOTIFY is only a wake-up signal: consumers always read the tables, and fall back to
  polling if the LISTEN connection drops, so a lost notification delays work but never
  loses it.
* Results are **typed**. The prompts keep the book's `ACTION=…; CONFIDENCE=…; SIZE_PCT=…`
  trailers, and the server parses them into JSON fields. Each run also stores the exact
  market data every analyst saw, and the token usage per model.

### Stack

Python 3.12 · FastAPI · Pydantic v2 / pydantic-settings · LangGraph + LangChain
(Anthropic, OpenAI) · SQLAlchemy 2 (async, asyncpg) + Alembic · PostgreSQL ·
yfinance · structlog · Prometheus · pytest · ruff · mypy · uv · Docker ·
GitHub Actions

## Quick start (local, no Docker)

Requires [uv](https://docs.astral.sh/uv/) and a PostgreSQL 14+ database. The quickest
local Postgres:

```bash
docker run -d --name ic-pg -p 5432:5432 -e POSTGRES_USER=ic -e POSTGRES_PASSWORD=ic \
  -e POSTGRES_DB=ic postgres:16-alpine
```

No Docker? Install PostgreSQL natively, or use a free hosted database (Neon, Supabase)
and put its URL in `DATABASE_URL`.

```bash
uv sync                      # creates .venv with Python 3.12 + all deps
cp .env.example .env         # Windows: copy .env.example .env  — then add your keys
uv run ic serve              # applies migrations, then http://127.0.0.1:8000/docs
```

**Try it without API keys or spend:** set `USE_FAKE_LLM=true` and
`USE_FAKE_MARKET_DATA=true` in `.env`. The models then return canned answers and prices
are synthetic.

```bash
# Submit a committee run (add -H "X-API-Key: ..." if API_KEYS is set)
curl -X POST localhost:8000/v1/committee/runs -H "Content-Type: application/json" -d '{"ticker":"MSFT"}'
# Stream progress, then read the result
curl -N localhost:8000/v1/runs/<id>/events
curl    localhost:8000/v1/runs/<id>
```

One-off runs from the terminal (no server, no database):

```bash
uv run ic committee MSFT     # Stage 1 → JSON
uv run ic pipeline  MSFT     # committee + debate → JSON
```

## Full stack with Docker

```bash
cp .env.example .env         # add ANTHROPIC_API_KEY, OPENAI_API_KEY, API_KEYS
docker compose up --build    # api :8000, worker, postgres
docker compose up --build --scale worker=3   # more workers
```

## API

| Method | Path | Purpose |
|---|---|---|
| POST | `/v1/committee/runs` | `{ticker}`: run the committee → `202 {id}` |
| POST | `/v1/pipeline/runs` | `{ticker}`: committee, then debate → `202 {id}` |
| GET | `/v1/runs/{id}` | status + typed result + token usage |
| GET | `/v1/runs/{id}/events` | SSE progress (`started`, `node_completed`, `completed`/`failed`, `end`) |
| GET | `/v1/runs?ticker=&kind=&status=&limit=&offset=` | history |
| POST | `/v1/backtests` | `{universe, start, end, rebalance_freq}` → `202 {id}` |
| GET | `/v1/backtests/{id}` · `/events` | metrics, trades, equity curve · SSE per decision |
| GET | `/v1/market/{ticker}` · `/v1/market/macro` | the raw (cached) inputs the analysts see |
| GET | `/healthz` · `/readyz` · `/metrics` | liveness · DB, LISTEN and queue depth · Prometheus |

Every `/v1` route requires `X-API-Key` when `API_KEYS` is set. Run creation is rate-limited
per key (`RATE_LIMIT_RUNS`, counted in Postgres). Interactive docs are at `/docs`.

## Configuration

Everything is set by environment variables or `.env`. See [`.env.example`](.env.example)
for the full list. The most important ones:

* `ANTHROPIC_API_KEY` is required. `OPENAI_API_KEY` is needed only for pipeline runs
  (the Bear role).
* `API_KEYS`: comma-separated client keys. **Leave it empty only for local development.**
* `DATABASE_URL`: the PostgreSQL database (required). `postgres://` URLs and
  `sslmode=` are accepted as cloud providers issue them.
* `RUN_WORKER_IN_API`, `WORKER_CONCURRENCY`: where and how many jobs execute.
* `MODEL_*`: the model for each role. Defaults match the original scripts.
* `RISK_MAX_VOL` / `RISK_MAX_SIZE_PCT` / `RISK_MIN_CONFIDENCE`: the risk rules.
* `BACKTEST_MAX_DECISIONS`: spend guard. A backtest needing more committee runs than this
  is rejected.

## Deploying to the cloud

The same image runs anywhere that runs containers, such as AWS ECS/Fargate, Google Cloud
Run, Azure Container Apps or Kubernetes:

1. Build and push the image (`docker build -t <registry>/investment-committee .`).
2. Provision managed **PostgreSQL** (RDS, Cloud SQL, Azure Database, Neon, …) and set
   `DATABASE_URL`. Nothing else is needed. If you put a connection pooler in front of
   it, use **session** mode: LISTEN/NOTIFY does not work through transaction pooling.
3. Store `ANTHROPIC_API_KEY`, `OPENAI_API_KEY` and `API_KEYS` in the platform's secret
   manager. Never bake them into the image.
4. Run `ic migrate` once per release. Then deploy:
   * **api**: default command, port 8000, `AUTO_MIGRATE=false` when running several
     replicas, health check `/healthz`.
   * **worker**: command `ic worker`, with `RUN_WORKER_IN_API=false` on the api. It must
     stay running with CPU always allocated; on Cloud Run that means "CPU always
     allocated" with min instances ≥ 1. Give it a stop grace period: on SIGTERM it marks
     its in-flight jobs failed and exits.
   * Or a single service: leave `RUN_WORKER_IN_API=true` and deploy only the api.
5. Scrape `/metrics` (API) and `:WORKER_METRICS_PORT` (workers).

## Backtests

`POST /v1/backtests` runs the committee for each ticker on each rebalance date, then
reports hit rate, cumulative return, Sharpe and max drawdown. The caveats from the chapter
still apply, and are returned with every result:

* Every decision uses **live** data. There is no point-in-time replay.
* There is no control for leakage from the models' training cutoffs.
* There are no transaction costs or slippage.

## Development

```bash
uv run pytest            # fake LLMs + synthetic market data, against real Postgres:
                         # TEST_DATABASE_URL if set, else a throwaway server (pgserver)
uv run ruff check src tests
uv run mypy src
uv run alembic revision --autogenerate -m "describe change"   # new migration
```

## Project layout

```
src/ic/
├── config.py            settings (env / .env)
├── llm.py               model for each role, concurrency cap, offline fake model
├── domain.py            typed results (committee, debate, backtest)
├── agents/              LangGraph graphs: committee.py, debate.py, prompts, parsers
├── market/              yfinance fetchers, synthetic data, Postgres cache, async service
├── backtest/engine.py   walk-forward, equity curve, metrics
├── db/                  models, sessions, LISTEN/NOTIFY listener, Alembic migrations
├── jobs/                runner, Postgres queue + worker loop, `ic worker` entry
├── api/                 FastAPI app, routes, schemas, auth/rate limit, SSE
└── cli.py               `ic serve | worker | migrate | committee | pipeline`
tests/                   API, agents, parsing, backtest, Postgres state
investment_committee.py  ┐
adversarial_debate.py    ├ original chapter scripts (unchanged, still runnable)
backtest.py              ┘
```
