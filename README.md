# Reliable Webhook Engine

An open-source project for accepting business events and eventually delivering them to external HTTP endpoints despite receiver outages, duplicate notifications, and process crashes. The engine is domain-agnostic. The current demo uses simulated payment events and requires no financial services.

**Milestone 2 implements durable ingestion.** The API registers producers, issues credentials, manages endpoints and subscriptions, and commits an event, matching delivery jobs and initial outbox rows together. Jobs and outbox rows remain pending until a later milestone supplies the relay and workers. See the [architecture](docs/architecture.md) and [implementation roadmap](docs/implementation-roadmap.md).

```mermaid
flowchart LR
  P[Producer] -->|Authenticated event and idempotency key| A[FastAPI]
  A -->|One transaction| DB[(PostgreSQL)]
  DB --> E[Immutable event]
  DB --> D[Pending deliveries]
  DB --> O[Pending outbox rows]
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

The registration check rejects unsupported schemes, URL credentials, fragments and unsafe IP literals by default. It performs no outbound requests or DNS resolution. Before enabling external delivery, the worker will need DNS and destination validation through connection establishment, redirect controls, HMAC signing and protected signing-secret provisioning. Administrative access uses one bootstrap token. There is no per-administrator audit or ingress quota yet. Use TLS and request limits at the ingress for any deployment beyond local development.

## Verify

```sh
make install lint test   # Python 3.12
make integration         # Real PostgreSQL and Redis in Compose
python3.12 scripts/demo_milestone_2.py
```

Open [interactive OpenAPI](http://127.0.0.1:8000/docs) for all request models and filters. See the [database design](docs/database-design.md), [failure scenarios](docs/failure-scenarios.md), and [learning guide](docs/learning-guide.md). No performance benchmarks have been run.

Released under the [MIT License](LICENSE).
