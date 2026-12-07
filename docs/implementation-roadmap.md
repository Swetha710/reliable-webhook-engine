# Implementation roadmap

Milestones 1 and 2 are implemented. Obtain explicit approval before starting Milestone 3. Keep business-independent engine code under `backend/` and place payment demo components under `demo/` once implemented.

| Milestone | Scope | Exit evidence |
| --- | --- | --- |
| 1. Foundation ✓ | Architecture proposal, assumptions, decisions, FastAPI, PostgreSQL and Redis clients, Compose, health probes, lint, tests and CI definition | Lint, unit tests, live dependencies, Compose smoke check and local commit where supported |
| 2. Durable ingestion ✓ | Alembic schema, producer credentials, endpoints, subscriptions, idempotent ingestion and transactional outbox | Concurrent replays, transaction rollback, tenancy isolation and ingestion during Redis outages |
| 3. Queue and workers | Stream adapter, relay claims, consumer groups, bounded async HTTP, leases and acknowledgments | Relay and worker restarts, duplicate delivery references, stale claim fencing |
| 4. Failure recovery | Retry policies and jitter, scheduler, dead letters, replay audit, reconciliation and development fault injection | Retry timing, exhausted attempts, replay races and recovery after stream loss |
| 5. Security and traffic control | HMAC, durable receiver deduplication, SSRF defense, distributed token bucket and backpressure | Signature rejection, exact body verification, guarded connection tests and shared limits |
| 6. Payment demo | MockBank ledger, PayFlow intents and local outbox, reconciliation, ShopKart consumer | Restart after bank success, reconciliation without recharging, and idempotent order confirmation |
| 7. Dashboard and observability | Real-data React dashboard, management APIs, timelines, replay, demo controls, structured logs and Prometheus metrics | Playwright flows covering registration, delivery, retry, dead letter, replay and metrics |
| 8. Engineering validation | Load scripts, one- versus multi-worker benchmarks, failure validation, security review, ER diagram, learning guide and cleanup | Reproducible measurements with environment and parameters, final CI and validation report |

## Handoff

The next milestone is the Redis Streams adapter, outbox relay and delivery worker infrastructure. Preserve PostgreSQL as the authoritative state store and keep Redis off the synchronous ingestion path. Use generation-zero outbox rows as the relay input and preserve the guarded ownership model that the lease and token fields support. Before making outbound HTTP calls, implement the required SSRF safeguards and signing, or keep the worker path restricted to an explicitly isolated development receiver. Plan the disposition of pending jobs when a destination is changed or disabled. Apply later database changes through new Alembic revisions.

## Verification record

Milestone 1 baseline was rerun with Python 3.12.11, PostgreSQL 16.9 and Redis 7.4.9 on macOS arm64. All six baseline checks passed.

Milestone 2 passed Ruff lint and format checks. All 64 pytest cases passed with real native PostgreSQL and Redis, including 20 integration cases. Alembic applied revision `0001` on fresh databases and reported no model drift. The HTTP demo passed with Redis running and with Redis stopped. The two runs produced four events, eight pending delivery jobs, eight pending outbox rows and zero attempts. An additional HTTP check restarted the Uvicorn process and retrieved an earlier event, then received the same acceptance from a repeated request.

Compose v2.36.2 validated the default and test profiles. This host has no Docker Engine, so the containerized integration command and Compose startup remain unverified locally. The committed GitHub Actions workflow defines those checks. See the [test and demo procedures](testing.md).
