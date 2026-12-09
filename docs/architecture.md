# Architecture

Milestone 5 runs the API-to-worker path through PostgreSQL and Redis Streams. The dashboard in the platform diagram describes later work. Current outbound HTTP is restricted to allowlisted loopback demo receivers.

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

## Publication, delivery and recovery

```mermaid
sequenceDiagram
  participant D as PostgreSQL
  participant R as Relay
  participant Q as Redis Streams
  participant W as HTTP worker
  participant H as Demo receiver
  R->>D: Claim outbox and commit token plus lease
  R->>Q: XADD reference
  R->>D: Persist stream ID with current token
  W->>Q: XREADGROUP or XAUTOCLAIM
  W->>D: Claim delivery and commit
  W->>Q: Acquire atomic rate-limit permissions
  W->>D: Revalidate destination and commit started attempt
  W->>H: Send signed HTTP within deadline
  H-->>W: HTTP status
  W->>D: Commit final attempt plus delivery state
  W->>Q: XACK
```

Redis may hand an entry to a worker immediately after XADD, while the relay is still recording publication in PostgreSQL. A worker verifies the referenced outbox row and claims the logical delivery in PostgreSQL. Row locks are held only in short database transactions. HTTP and Redis calls happen outside those transactions.

The relay reclaims expired publication leases. Workers reclaim idle Redis pending entries, then acquire PostgreSQL ownership before sending. A separate reconciliation pass in the relay probes aged publications for eligible jobs and generates a replacement when the broker's original entry has no effective processing path. See [delivery semantics](delivery.md) and [failure scenarios](failure-scenarios.md).

## Retry, outbound security, and traffic control

The worker persists retry times using capped exponential backoff with full jitter. Valid Retry-After on 429 and 503 sets a floor up to 24 hours. Scheduling runs before Redis work in the relay and uses a PostgreSQL transaction with skip-locked claims. Concurrent replay requests serialize on the job row. Replay grants a fresh copy of the original retry budget. [Delivery guarantees](delivery-guarantees.md)

The worker acquires endpoint and optional producer or global tokens atomically using Redis server time. A permit denial or limiter outage defers work and consumes no HTTP attempt. Rate limits bound starts over time, concurrency limits bound in-flight work, backoff spaces failures, and backpressure limits demand on saturated parts of the system.

The worker signs each request using HMAC-SHA256 over the timestamp, identities and exact body bytes. Bind signed event identity to the body, verify it at the receiver, and deduplicate receipt with a durable unique constraint in the business transaction. Signing secrets use authenticated encryption with a configured master key. Dispatch and transport both enforce the literal loopback allowlist, with redirects and environment proxies disabled. Verified DNS pinning or independent egress enforcement is required before enabling external delivery. [Security boundary](security.md)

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
| `GET /deliveries/dead-letter`, `POST /deliveries/{delivery_id}/replay`, `GET /deliveries/{delivery_id}/replays` | Producer bearer. Replay requires `Idempotency-Key`. Dead-letter listing filters by endpoint, event type, failure reason, lower inclusive and upper exclusive dead-letter dates, and replay eligibility. |
| `GET /deliveries`, `GET /deliveries/{delivery_id}`, `GET /deliveries/{delivery_id}/attempts` | Producer bearer. Filter jobs by `status`, `endpoint_id` or `event_id`. |

The key header accepts 1–128 ASCII characters, beginning with an alphanumeric character and continuing with alphanumerics or dots, underscores, colons and hyphens. Resource errors use `{"error":{"code":"...","message":"..."}}`. Authentication failures use 401 with a Bearer challenge, valid keys for inactive producers receive 403, and foreign resource IDs receive the same 404 as missing IDs. Invalid inputs return 422, and an oversized event request body returns 413. Authentication is checked at the request boundary. Revocation or producer deactivation applies to subsequent authentications and does not cancel an already authenticated in-flight request.
