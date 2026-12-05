# Implementation roadmap

The user authorized Milestone 1 only. Obtain explicit approval before starting Milestone 2. Keep business-independent engine code under `backend/` and place payment demo components under `demo/` once implemented.

| Milestone | Scope | Exit evidence |
| --- | --- | --- |
| 1. Foundation | Architecture proposal, assumptions, decisions, FastAPI, PostgreSQL and Redis clients, Compose, health probes, lint, tests and CI definition | Lint, unit tests, live dependencies, Compose smoke check and local commit where supported |
| 2. Durable ingestion | Alembic schema, producer credentials, endpoints, subscriptions, idempotent ingestion and transactional outbox | Concurrent replays, transaction rollback, tenancy isolation and ingestion during Redis outages |
| 3. Queue and workers | Stream adapter, relay claims, consumer groups, bounded async HTTP, leases and acknowledgments | Relay and worker restarts, duplicate delivery references, stale claim fencing |
| 4. Failure recovery | Retry policies and jitter, scheduler, dead letters, replay audit, reconciliation and development fault injection | Retry timing, exhausted attempts, replay races and recovery after stream loss |
| 5. Security and traffic control | HMAC, durable receiver deduplication, SSRF defense, distributed token bucket and backpressure | Signature rejection, exact body verification, guarded connection tests and shared limits |
| 6. Payment demo | MockBank ledger, PayFlow intents and local outbox, reconciliation, ShopKart consumer | Restart after bank success, reconciliation without recharging, and idempotent order confirmation |
| 7. Dashboard and observability | Real-data React dashboard, management APIs, timelines, replay, demo controls, structured logs and Prometheus metrics | Playwright flows covering registration, delivery, retry, dead letter, replay and metrics |
| 8. Engineering validation | Load scripts, one- versus multi-worker benchmarks, failure validation, security review, ER diagram, learning guide and cleanup | Reproducible measurements with environment and parameters, final CI and validation report |

## Handoff

Foundation implementation is in `backend/app/`, infrastructure is in `docker-compose.yml`, and tests are in `backend/tests/`. No domain tables or external delivery code are present. Keep new schema changes in Alembic, preserve the health contracts, and run the existing verification targets when adding Milestone 2 integration tests.

Milestone 1 verification on macOS arm64 used Python 3.12.11, PostgreSQL 16.9 and Redis 7.4.9. Ruff passed and all six pytest cases passed, including the live dependency test. An HTTP smoke test observed readiness return 200, then 503 during a Redis outage while liveness stayed 200, and then 200 again after Redis restarted. Compose v2.36.2 validated both the default and test profiles. Container startup still needs verification on a Docker host. The GitHub Actions workflow defines that check.
