# Reliable Webhook Engine

An open-source project for accepting business events and delivering them asynchronously to configured receivers despite receiver outages, duplicate notifications, and process crashes. The engine is domain-agnostic. The current demo uses simulated payment events and requires no financial services.

**Milestone 5 signs demo deliveries and enforces shared Redis rate limits.** The ingest API commits events, matching delivery jobs and outbox rows in PostgreSQL. An independent relay publishes references to Redis Streams, where independent workers claim delivery jobs, send HTTP requests and commit attempt history. [Architecture](docs/architecture.md) · [Roadmap](docs/implementation-roadmap.md)

```mermaid
flowchart LR
  P[Producer] -->|HTTP 202 after commit| A[FastAPI]
  A -->|Event, jobs, outbox| DB[(PostgreSQL)]
  DB -->|Lease outbox| R[Relay]
  R -->|Publish references| S[(Redis Streams)]
  S -->|Consumer group| W[Worker]
  W -->|Record attempt and outcome| DB
  W -->|HTTP POST| E[Allowlisted demo receiver]
```

## Run locally

Use Docker with Compose v2, GNU Make, and OpenSSL. The local API binds to loopback. PostgreSQL and Redis stay on the Compose network.

```sh
cp .env.example .env  # First run only
export ADMIN_API_KEY="$(openssl rand -hex 32)"
make up
curl -fsS http://127.0.0.1:8000/health
curl -fsS http://127.0.0.1:8000/ready/ingestion
```

Keep the same `ADMIN_API_KEY` in your shell for the examples. For a stable value across shells, set it in the untracked `.env` and export the same value when running client commands. The one-shot `migrate` service runs `alembic upgrade head` before the API starts. Run `make migrate` to apply migrations separately, or use `cd backend && alembic upgrade head` with `DATABASE_URL` set for a standalone instance. Run `make down` to stop services and preserve the named volumes.

| Probe | Behavior |
| --- | --- |
| `GET /health` | Liveness, independent of both dependencies. |
| `GET /ready/ingestion` | Verifies PostgreSQL can query the events table. This is the Compose API health check. |
| `GET /ready` | Original infrastructure diagnostic. Reports PostgreSQL and Redis separately and returns 503 if either is down. |

## Configure and publish an event

The admin bearer key can manage producers and issue or revoke credentials. With `ADMIN_API_KEY` unset, administrative routes deny access. A producer API key can access resources owned by that producer. Credential creation is the only response containing the plaintext key. The examples use `jq` to extract values. The demo below provides the same flow without `jq`.

```sh
BASE=http://127.0.0.1:8000/api/v1
PRODUCER_ID=$(curl -fsS "$BASE/producers" \
  -H "Authorization: Bearer $ADMIN_API_KEY" -H 'Content-Type: application/json' \
  -d '{"name":"PayFlow"}' | jq -r .id)
PRODUCER_KEY=$(curl -fsS "$BASE/producers/$PRODUCER_ID/credentials" \
  -H "Authorization: Bearer $ADMIN_API_KEY" -H 'Content-Type: application/json' \
  -d '{}' | jq -r .api_key)
ENDPOINT_ID=$(curl -fsS "$BASE/endpoints" \
  -H "Authorization: Bearer $PRODUCER_KEY" -H 'Content-Type: application/json' \
  -d '{"name":"ShopKart","url":"https://shopkart.example/webhook"}' | jq -r .id)
curl -fsS "$BASE/endpoints/$ENDPOINT_ID/subscriptions" \
  -H "Authorization: Bearer $PRODUCER_KEY" -H 'Content-Type: application/json' \
  -d '{"event_type":"payment.succeeded"}'
curl -fsS "$BASE/events" \
  -H "Authorization: Bearer $PRODUCER_KEY" -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: payment-PAY001-succeeded' \
  -d '{"event_type":"payment.succeeded","data":{"payment_id":"PAY001","amount":2000}}'
```

HTTP 202 confirms PostgreSQL committed the event and its initial delivery work. An event with zero matches is still accepted. Subscriptions match the exact, case-sensitive event type at acceptance. Adding a subscription later does not backfill earlier events. Reuse the same key and same request after a timeout or uncertain commit. The API returns the original acceptance for an equivalent request and returns 409 if the event type or canonical data differs. See the [testing guide](docs/testing.md) for demo and outage procedures.

## Configuration

| Variable | Use |
| --- | --- |
| `ADMIN_API_KEY` | A high-entropy bootstrap bearer token, minimum 32 characters. Unset disables admin access. |
| `POSTGRES_USER`, `POSTGRES_PASSWORD`, `POSTGRES_DB` | Compose database settings. Use URI-safe values for Compose DSN interpolation. |
| `API_PORT` | Loopback host port, default `8000`. |
| `DATABASE_URL`, `REDIS_URL` | Required for a standalone API. Use a single-host `postgresql+asyncpg://` DSN. Compose supplies both. |
| `HEALTH_TIMEOUT_SECONDS` | Timeout per dependency probe, default 2 seconds. |
| `ENVIRONMENT`, `DEVELOPMENT_ENDPOINT_HOSTS` | Local endpoint exceptions require `development` or `test` and an exact JSON list such as `["shopkart","localhost"]`. Default is an empty list. |

Registration validates URL structure. Actual dispatch requires explicit development or test mode, checks the stored snapshot and current endpoint, and uses an exact allowlist of literal loopback HTTP URLs. The worker disables redirects and environment proxies. External outbound delivery requires signing, protected secret storage and connection-time SSRF defenses.

## Run the delivery demo

Keep the same admin key used by the API and start the opt-in delivery profile. Compose launches the relay, worker and demo receiver as separate processes. The receiver and worker share a container network namespace so the receiver can bind only to loopback.

```sh
make install
export SIGNING_MASTER_KEY="$(python3.12 -c 'from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())')"
make delivery-up
python3.12 scripts/demo_milestone_5.py
docker compose --profile delivery ps
```

Keep the same master key across restarts and store it outside Git. The demo stages and activates an endpoint key, sends two signed events, and verifies a durable rate-limit deferral before both complete. External HTTPS delivery remains disabled. [Signing and rotation](docs/security.md) · [Rate limits and benchmark](docs/rate-limiting.md) · [Retry and replay](docs/delivery-guarantees.md)

## Verify

```sh
make install lint test   # Python 3.12
make integration         # Real PostgreSQL and Redis in Compose
python3.12 scripts/demo_milestone_2.py
```

Open [interactive OpenAPI](http://127.0.0.1:8000/docs) for all request models and filters. See the [database design](docs/database-design.md), [failure scenarios](docs/failure-scenarios.md), and [learning guide](docs/learning-guide.md). The [rate-limit benchmark](docs/rate-limiting.md) records current controlled local measurements.

Released under the [MIT License](LICENSE).
