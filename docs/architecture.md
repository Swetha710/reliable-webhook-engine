# Architecture proposal

Milestone 1 runs the API, PostgreSQL, and Redis. The paths below describe the target architecture.

```mermaid
flowchart LR
  P[Producer] -->|Authenticated event| A[FastAPI]
  UI[Dashboard] -->|Management API| A
  A -->|One transaction| DB[(PostgreSQL)]
  DB -->|Claim outbox batch| R[Outbox relay]
  R -->|XADD delivery reference| Q[(Redis Streams)]
  Q -->|Consumer group| W[Delivery workers]
  W -->|Claim and finalize| DB
  W -->|Token bucket| Q
  W -->|Signed HTTP| E[Subscriber endpoint]
  S[Scheduler and reconciler] -->|Create due outbox notifications| DB
```

## Storage and ingestion

Authenticate producer API keys against stored hashes and scope access by producer. In a single transaction, insert an immutable event, fan out to matching enabled subscriptions, and write delivery and outbox rows. A unique producer and idempotency-key pair arbitrates concurrent duplicates. Compare canonical request hashes to distinguish repeats from conflicts. HTTP 202 follows the database commit and means durable acceptance.

The proposed schema uses producers and credentials, endpoints and subscriptions, events, delivery jobs, delivery attempts, outbox entries, and replay audit records. Use one original delivery per event and endpoint. Reuse that job for replay, increment its generation, and preserve every attempt. Index due work, expired leases, and producer-scoped list queries. Define the DDL and finalize the ER diagram with the Milestone 2 migrations.

## Publication, delivery, and recovery

The relay claims a bounded batch with `FOR UPDATE SKIP LOCKED`, committing a lease and token before publishing. `XADD` sends a delivery reference. A separate token-guarded transaction marks publication complete. A failed or abandoned relay claim can be retried. A crash between publication and the completion commit can create duplicate notifications.

A queue adapter exposes publication, receipt, recovery and acknowledgment. Workers use `XREADGROUP` for new messages, `XPENDING` for pending-entry visibility, `XAUTOCLAIM` for abandoned messages, and `XACK` after PostgreSQL records a durable outcome or recovery path. Workers obtain database leases before HTTP and use claim tokens to fence stale results. Bounded worker concurrency and prefetch protect resources. Plan endpoint-aware dispatch and bounded request deadlines so a slow destination has limited impact on others.

Before a send, durably record an attempt as started. A process crash can leave its outcome unknown. Once the lease expires, recovery closes the unfinished attempt as unknown and applies the retry budget. The durability boundary is PostgreSQL. The scheduler makes due jobs publishable and the reconciler recreates missing notifications by checking authoritative state, including after Redis loses previously published messages. Bound scans and avoid notification floods with a repair interval and transactional deduplication of active outbox entries.

## Retry, security, and traffic control

Use persisted retry times and capped exponential backoff with full jitter. For retryable 429 responses, use a valid Retry-After value as a minimum delay subject to a documented operational limit. Permanent or exhausted failures become dead letters. Concurrent replay requests serialize on the job row. Replay grants a fresh retry budget and preserves the original event identity.

Acquire per-endpoint and optional platform tokens atomically using Redis server time, with a configured sustained rate and burst capacity. A permit denial or limiter outage defers work and consumes no HTTP attempt. Rate limits bound starts over time, concurrency limits bound in-flight work, backoff spaces failures, and backpressure limits demand on saturated parts of the system.

Sign each request using HMAC-SHA256 over the timestamp and exact body bytes. Bind signed event identity to the body, verify it at the receiver, and deduplicate receipt with a durable unique constraint in the business transaction. Store signing secrets encrypted with externally managed key material. Validate destination URLs, pin the checked DNS addresses through connection establishment, preserve TLS hostname verification, disable redirects and environment proxies, and keep local receiver exceptions explicit and development-only.

## Assumptions and limits

PostgreSQL durability depends on configuration, storage and backup practices. Scheduling and recovery are eventually consistent and require running relay, worker and reconciliation processes. An HTTP success followed by a worker crash before the database commit can result in another HTTP delivery. Stable identity enables idempotent receivers. There is no global ordering guarantee, and exhausted jobs require operator action. Metrics should use low-cardinality labels and logs should exclude credentials, payloads and raw receiver responses.
