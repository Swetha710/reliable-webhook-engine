# Reliable Webhook Engine

An open-source portfolio project for delivering business events to external HTTP endpoints despite receiver outages, duplicate notifications, and process crashes. The engine is domain-agnostic. A simulated payment workflow will exercise it without real financial services or credentials.

**Milestone 1** supplies a FastAPI service, asynchronous PostgreSQL and Redis clients, liveness and readiness probes, local Compose infrastructure, automated tests, and a CI workflow. The [architecture proposal](docs/architecture.md) describes the intended delivery engine. The [implementation roadmap](docs/implementation-roadmap.md) tracks implemented and planned work.

```mermaid
flowchart LR
  Client -->|Health and readiness| API[FastAPI]
  API -->|SELECT 1| PG[(PostgreSQL)]
  API -->|PING| Redis[(Redis)]
```

## Run locally

Use Docker with the Compose v2 plugin and GNU Make. The defaults use development credentials and bind only the API to a host loopback port. PostgreSQL and Redis are reachable inside the Compose network.

```sh
cp .env.example .env
make up
curl -fsS http://127.0.0.1:8000/health
curl -fsS http://127.0.0.1:8000/ready
```

Open [FastAPI's interactive documentation](http://127.0.0.1:8000/docs). Run `make down` to stop the stack while keeping the named volumes.

| Endpoint | Behavior |
| --- | --- |
| `GET /health` | Returns 200 with `{"status":"ok"}` when the API process answers. |
| `GET /ready` | Checks PostgreSQL with `SELECT 1` and Redis with `PING` in parallel. Returns 200 when both respond and 503 otherwise. The body includes `ready`, `postgres`, and `redis` booleans. |

## Configuration

Compose reads the optional `.env` file. A standalone API process reads its environment directly.

| Variable | Use |
| --- | --- |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Compose database settings. When interpolated into the Compose DSN, use URI-safe characters. Use a separately encoded DSN for credentials containing URL delimiters. |
| `API_PORT` | Loopback host port, default `8000`. |
| `DATABASE_URL` | Required for a standalone API. Use a single-host `postgresql+asyncpg://` DSN. Compose provides this automatically. |
| `REDIS_URL` | Required for a standalone API. Compose provides `redis://redis:6379/0`. |
| `HEALTH_TIMEOUT_SECONDS` | Timeout per dependency probe, default 2 seconds. Must be greater than 0 and at most 10. |

## Verify and explore

```sh
make install lint test   # Requires Python 3.12 on the host
docker compose config --quiet
make integration        # Runs the integration test against live containers
```

With the stack running, stop Redis using `docker compose stop redis`. The liveness endpoint should still return 200 and readiness should return 503 with `redis: false`. Restart Redis with `docker compose start redis` and poll readiness until it returns 200. Repeat for PostgreSQL to see the independent dependency check.

FastAPI supplies routing and OpenAPI. Pydantic validates configuration. SQLAlchemy with asyncpg manages PostgreSQL connections, and redis-py provides the asynchronous Redis client. Compose runs the local dependencies. Ruff, pytest and GitHub Actions provide verification. Alembic, HTTP delivery, React and Playwright are scheduled on the roadmap.

The planned delivery lifecycle is durable acceptance, outbox publication, leased delivery, and success or a durable retry or dead-letter decision. Only the infrastructure and probes are available in this milestone. The local stack uses demo credentials, has no application authentication yet, and is for local development. No throughput or latency benchmarks have been collected. See the [decision records](docs/adr/README.md) for the design trade-offs.

Released under the [MIT License](LICENSE).
