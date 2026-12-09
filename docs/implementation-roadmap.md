# Implementation roadmap

Milestones 1 through 5 are implemented for the restricted loopback scope. Obtain explicit approval before starting Milestone 6. Keep business-independent engine code under `backend/` and place payment demo components under `demo/` once implemented.

| Milestone | Scope | Exit evidence |
| --- | --- | --- |
| 1. Foundation ✓ | Architecture proposal, assumptions, decisions, FastAPI, PostgreSQL and Redis clients, Compose, health probes, lint, tests and CI definition | Lint, unit tests, live dependencies, Compose smoke check and local commit where supported |
| 2. Durable ingestion ✓ | Alembic schema, producer credentials, endpoints, subscriptions, idempotent ingestion and transactional outbox | Concurrent replays, transaction rollback, tenancy isolation and ingestion during Redis outages |
| 3. Queue and workers ✓ | Stream adapter, relay claims, consumer groups, bounded async HTTP, leases and acknowledgments | Relay and worker restarts, duplicate delivery references, stale claim fencing |
| 4. Failure recovery ✓ | Retry policies and jitter, durable scheduler, dead-letter inspection, replay audit and broader failure injection | Retry timing, exhausted attempts, replay races and recovery after stream loss |
| 5. Security and traffic control ✓ (demo scope) | HMAC, authenticated receiver delivery, SSRF defense, distributed token bucket and backpressure | Signature rejection, exact body verification, guarded connection tests and shared limits |
| 6. Payment demo | MockBank ledger, PayFlow intents and local outbox, reconciliation, ShopKart consumer | Restart after bank success, reconciliation without recharging, and idempotent order confirmation |
| 7. Dashboard and observability | Real-data React dashboard, management APIs, timelines, replay, demo controls, structured logs and Prometheus metrics | Playwright flows covering registration, delivery, retry, dead letter, replay and metrics |
| 8. Engineering validation | Load scripts, one- versus multi-worker benchmarks, failure validation, security review, ER diagram, learning guide and cleanup | Reproducible measurements with environment and parameters, final CI and validation report |

## Handoff

Milestone 6 adds payment reconciliation. Preserve the signed delivery and Redis fail-closed path. External HTTPS delivery remains gated on verified DNS pinning or trusted egress enforcement.

## Verification record

Milestone 1 baseline was rerun with Python 3.12.11, PostgreSQL 16.9 and Redis 7.4.9 on macOS arm64. All six baseline checks passed.

Milestone 2 passed Ruff lint and format checks. All 64 pytest cases passed with real native PostgreSQL and Redis, including 20 integration cases. Alembic applied revision `0001` on fresh databases and reported no model drift. The HTTP demo passed with Redis running and with Redis stopped. The two runs produced four events, eight pending delivery jobs, eight pending outbox rows and zero attempts. An additional HTTP check restarted the Uvicorn process and retrieved an earlier event, then received the same acceptance from a repeated request.

Compose v2.36.2 validated the default and test profiles. This host has no Docker Engine, so the containerized integration command and Compose startup remain unverified locally. The committed GitHub Actions workflow defines those checks. See the [test and demo procedures](testing.md).

Milestone 3 reran the untouched 64-test baseline and passed the expanded 104-test suite on the same Python, PostgreSQL and Redis versions. The expanded suite includes 62 unit and 42 integration tests. Alembic upgraded a populated revision `0001` database to `0002` with the old job and outbox intact and an unset historical URL. Alembic reported no model drift. Native API, relay, worker and receiver processes produced one 204 success and one 503 dead letter with one recorded attempt each. The stopped-Redis run accepted the event, kept ingestion ready and completed both jobs after Redis restarted. Redis reported zero pending entries after both demos. The worker handled SIGTERM and marked its heartbeat stopped. Compose configuration validation covered the delivery profile. Container execution remains unverified locally because Docker Engine is unavailable.

The Milestone 3 completion audit added a durable demo receiver ledger, verified deduplication after a real worker SIGKILL, tested slow receiver isolation and transaction release, and ran three controlled native benchmark configurations. Ruff and all 109 regression tests passed, along with all three benchmark cases. [Requirement matrix and measurements](milestone-3-audit.md)

Milestone 4 reran all 109 baseline tests and passed all 145 expanded regression cases on native PostgreSQL 16.9, Redis 7.4.9, and Python 3.12.11. Ruff passed and Alembic reported no model drift at revision `0003`. The live demo recorded 503/503/200, terminal 400, 429/200 after Retry-After, three 503s at exhaustion, and successful replay with 400/200 in the original delivery history. During an actual Redis shutdown and relay restart, PostgreSQL committed generation 1 for the due retry. The worker delivered it after Redis restarted. The integration tests also exercised concurrent scheduling, injected rollback and stale notifications. Docker and hosted CI were outside this native verification run.

Milestone 5 reran all 145 baseline tests and passed all 167 final tests on native PostgreSQL 16.9, Redis 7.4.9 and Python 3.12.11. The prior and new benchmark harnesses each passed three configurations. Ruff passed. Alembic applied revision `0004` to populated data with no schema drift. The live HTTP demo preserved retry and replay behavior under signing. During a real Redis stop, a durable deferral matured to a new outbox row with zero HTTP attempts and delivered after Redis restarted. The restrictive shared-bucket case completed 60 deliveries at 19.35 per second with zero duplicate effects. External DNS pinning and TLS handshake verification remain outside the enabled outbound path. Docker execution and hosted CI were outside this verification run. [Security](security.md) · [Benchmark](rate-limiting.md)
