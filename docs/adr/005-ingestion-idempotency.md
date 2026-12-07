# 005 PostgreSQL idempotency and ingestion transactions

**Status** Implemented in Milestone 2.

Use JSONB for producer-defined object payloads. The database can validate the top-level shape and supports later field queries. Store a separate SHA-256 fingerprint of request type and canonical data, because PostgreSQL JSONB does not preserve wire formatting or key order. Enforce uniqueness by producer and idempotency key. Database arbitration works across processes and continues through API restarts.

Separate events, delivery jobs and outbox rows because their cardinality and lifecycles differ. One immutable event can fan out to multiple jobs. Each job records destination-specific delivery state. An outbox row represents one publication generation and carries a separate lease and status. A service-owned transaction spans event, fan-out and outbox inserts so repository calls never finalize a subset of the logical write. Redis publication has a separate commit boundary and belongs in the later relay.

Use SQLAlchemy async sessions and asyncpg so the event loop can serve independent requests while database operations wait. A request transaction has one session and sequential statements. The connection pool bounds concurrent database work, while PostgreSQL's unique constraint protects correctness regardless of the number of API processes.
