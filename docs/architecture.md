# Architecture

Milestone 2 implements the API-to-PostgreSQL path. The outbox relay, Redis Streams transport, scheduler, workers and dashboard in the platform diagram are planned.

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

Producer keys are verified against stored hashes in a short database read. The ingestion service owns the write transaction and the API sends HTTP 202 after that transaction commits. PostgreSQL remains authoritative while Redis is down.

```mermaid
sequenceDiagram
  participant P as Producer
  participant A as FastAPI
  participant D as PostgreSQL
  P->>A: POST event with bearer and idempotency key
  A->>D: Authenticate producer
  A->>D: BEGIN and attempt event insert
  alt First accepted request
    A->>D: Set-based insert of jobs for active matching endpoints
    A->>D: Insert generation-zero outbox rows for those jobs
  else Existing key
    A->>D: Read stored fingerprint and original delivery count
  end
  alt Accepted or equivalent
    A->>D: COMMIT
    A-->>P: HTTP 202
  else Conflicting fingerprint
    A->>D: ROLLBACK
    A-->>P: HTTP 409
  end
```

```mermaid
flowchart LR
  E[payment.succeeded] -->|Active exact match| A[ShopKart job]
  E -->|Active exact match| B[Accounting job]
  E -.->|Different event type| C[Analytics excluded]
  A --> OA[Outbox generation 0]
  B --> OB[Outbox generation 0]
```

```mermaid
flowchart LR
  V[Validated request] --> E
  subgraph T[One PostgreSQL transaction]
    E[Event insert] --> D[Delivery job inserts]
    D --> O[Outbox inserts]
    E -.->|Error| R[Roll back all rows]
    D -.->|Error| R
    O -.->|Error| R
  end
  O --> C[Commit] --> H[HTTP 202]
```

The matching query runs at one Read Committed statement snapshot. Concurrent subscription or endpoint edits are reflected if they have committed before that statement starts. The winning event stores its original fan-out. A replay reads those same jobs without matching subscriptions again. See the [ER diagram and index rationale](database-design.md) and [concurrency and outage diagrams](failure-scenarios.md).

## Planned publication, delivery, and recovery

The relay claims a bounded batch with `FOR UPDATE SKIP LOCKED`, committing a lease and token before publishing. `XADD` sends a delivery reference. A separate token-guarded transaction marks publication complete. A failed or abandoned relay claim can be retried. A crash between publication and the completion commit can create duplicate notifications.

A queue adapter exposes publication, receipt, recovery and acknowledgment. Workers use `XREADGROUP` for new messages, `XPENDING` for pending-entry visibility, `XAUTOCLAIM` for abandoned messages, and `XACK` after PostgreSQL records a durable outcome or recovery path. Workers obtain database leases before HTTP and use claim tokens to fence stale results. Bounded worker concurrency and prefetch protect resources. Plan endpoint-aware dispatch and bounded request deadlines so a slow destination has limited impact on others.

Before a send, durably record an attempt as started. A process crash can leave its outcome unknown. Once the lease expires, recovery closes the unfinished attempt as unknown and applies the retry budget. The durability boundary is PostgreSQL. The scheduler makes due jobs publishable and the reconciler recreates missing notifications by checking authoritative state, including after Redis loses previously published messages. Bound scans and avoid notification floods with a repair interval and transactional deduplication of active outbox entries.

## Planned retry, outbound security, and traffic control

Use persisted retry times and capped exponential backoff with full jitter. For retryable 429 responses, use a valid Retry-After value as a minimum delay subject to a documented operational limit. Permanent or exhausted failures become dead letters. Concurrent replay requests serialize on the job row. Replay grants a fresh retry budget and preserves the original event identity.

Acquire per-endpoint and optional platform tokens atomically using Redis server time, with a configured sustained rate and burst capacity. A permit denial or limiter outage defers work and consumes no HTTP attempt. Rate limits bound starts over time, concurrency limits bound in-flight work, backoff spaces failures, and backpressure limits demand on saturated parts of the system.

Sign each request using HMAC-SHA256 over the timestamp and exact body bytes. Bind signed event identity to the body, verify it at the receiver, and deduplicate receipt with a durable unique constraint in the business transaction. Store signing secrets encrypted with externally managed key material. Validate destination URLs, pin the checked DNS addresses through connection establishment, preserve TLS hostname verification, disable redirects and environment proxies, and keep local receiver exceptions explicit and development-only.

## Assumptions and limits

PostgreSQL durability depends on configuration, storage and backup practices. Scheduling and recovery are eventually consistent and require running relay, worker and reconciliation processes. An HTTP success followed by a worker crash before the database commit can result in another HTTP delivery. Stable identity enables idempotent receivers. There is no global ordering guarantee, and exhausted jobs require operator action. Metrics should use low-cardinality labels and logs should exclude credentials, payloads and raw receiver responses.

## API surface

All resource routes are under `/api/v1`. Lists return `items`, `limit` and `offset`. The default page size is 50, the maximum is 100, and the maximum offset is 100,000. Resource lists sort by descending creation time and UUID as a tiebreaker. Attempt history sorts by ascending attempt number. Offset pagination can shift while concurrent inserts occur.

| Routes | Authorization and common filters |
| --- | --- |
| `POST /producers`, `GET /producers`, `GET/PATCH /producers/{producer_id}` | Admin bearer. List by `is_active`. |
| `POST /producers/{producer_id}/credentials`, `POST /producers/{producer_id}/credentials/{credential_id}/revoke` | Admin bearer. Issue with optional expiration and revoke idempotently. |
| `POST/GET /endpoints`, `GET/PATCH /endpoints/{endpoint_id}` | Producer bearer. List by `is_active`. |
| `POST/GET /endpoints/{endpoint_id}/subscriptions`, `DELETE /endpoints/{endpoint_id}/subscriptions/{subscription_id}` | Producer bearer. List by `event_type` and `is_active`. Create an inactive rule or delete and recreate a rule to change its activation. |
| `POST/GET /events`, `GET /events/{event_id}`, `GET /events/{event_id}/deliveries` | Producer bearer. Filter events by `event_type` and nested jobs by `status`. Publication requires `Idempotency-Key`. |
| `GET /deliveries`, `GET /deliveries/{delivery_id}`, `GET /deliveries/{delivery_id}/attempts` | Producer bearer. Filter jobs by `status`, `endpoint_id` or `event_id`. |

The key header accepts 1–128 ASCII characters, beginning with an alphanumeric character and continuing with alphanumerics or dots, underscores, colons and hyphens. Resource errors use `{"error":{"code":"...","message":"..."}}`. Authentication failures use 401 with a Bearer challenge, valid keys for inactive producers receive 403, and foreign resource IDs receive the same 404 as missing IDs. Invalid inputs return 422, and an oversized event request body returns 413. Authentication is checked at the request boundary. Revocation or producer deactivation applies to subsequent authentications and does not cancel an already authenticated in-flight request.
