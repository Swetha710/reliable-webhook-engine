# Architecture decision records

These records document the foundation and proposed choices for subsequent milestones.

| Decision | Rationale and trade-off |
| --- | --- |
| [001 PostgreSQL, short transactions and transactional outbox](001-durability.md) | Atomic acceptance and durable scheduling in one failure domain |
| [002 Redis Streams transport](002-transport.md) | Queue-specific primitives with a database repair path |
| [003 At-least-once processing and asyncio workers](003-workers.md) | Recoverability with bounded shared resources |
| [004 Distributed traffic control](004-traffic-control.md) | Worker-independent enforcement of endpoint traffic policy |
| [005 PostgreSQL idempotency and ingestion transactions](005-ingestion-idempotency.md) | JSONB, tenant-scoped uniqueness and the ingestion service's transaction boundary |
| [006 Controlled delivery, leases and notification recovery](006-controlled-delivery.md) | Independent commit boundaries, drift-safe routing and bounded recovery |
