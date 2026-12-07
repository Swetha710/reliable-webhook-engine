# 001 PostgreSQL, short transactions and transactional outbox

**Status** Ingestion transaction implemented. Relay claims are planned.

The ingest API must survive crashes between accepting an event and notifying workers. Persist events, intended deliveries and outbox entries in one PostgreSQL transaction. Uniqueness and foreign keys enforce identities and relationships across processes. Use short transactions to limit lock contention and connection occupancy. Relay and worker claims commit before network I/O, and a separate token-guarded transaction records the result.

This adds a relay and outbox maintenance. A direct database-and-queue dual write leaves windows for lost or phantom work. Storing delivery state in the queue would couple history and recovery to its retention and persistence policy.
