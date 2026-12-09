# Delivery guarantees

```mermaid
stateDiagram-v2
  [*] --> PENDING
  PENDING --> PROCESSING: due current generation claim
  PROCESSING --> PROCESSING: expired lease reclaimed with budget
  PROCESSING --> DELIVERED: HTTP 2xx
  PROCESSING --> RETRY_SCHEDULED: transient and budget remains
  PROCESSING --> DEAD_LETTER: terminal policy or exhausted budget
  RETRY_SCHEDULED --> PENDING: due time plus new outbox commit
  DEAD_LETTER --> PENDING: authorized replay plus audit and outbox commit
```

Only the job's current owner can finalize an attempt. Once the database commits a retry or terminal outcome, the worker can acknowledge Redis. Old publication generations are discarded after the job and outbox identities are verified. Notifications received in `RETRY_SCHEDULED` are redundant because the database owns the next scheduling instruction. Active duplicate processing notifications can remain pending. For an expired claim with an unfinished attempt, recovery marks the attempt `UNKNOWN` and can reclaim immediately within the remaining budget. Recovery never starts work from a terminal job.

## Retry policy

Default classification treats 2xx as success and 408, 429 and 5xx as transient. Other HTTP statuses are terminal. Timeouts and transport failures generally retry. Invalid HTTP configuration and TLS validation failures are terminal. DNS classifications use the underlying error code when available and unknown transport errors retry. These defaults describe policy, not receiver behavior. Now that real outbound traffic is restricted to literal loopback, DNS and TLS outcomes are exercised by the classifier tests. HTTP classification overrides are deliberately omitted.

The budget and backoff parameters are snapshotted on ingestion. Migration 0003 backfills these settings from the current endpoints for existing jobs and retains their lifetime attempt counts. The default budget is five started attempts. A worker's claim and a Redis publication use no HTTP budget. Backoff defaults to two seconds initially with a 300-second maximum and a multiplier of two.

```mermaid
flowchart LR
  N[Failed attempt n] --> B["min(maximum, initial × 2ⁿ⁻¹)"]
  B --> J[Full jitter between zero and base]
  J --> D[Take larger of jitter and valid Retry-After]
  D --> T[Persist UTC retry timestamp]
```

Full jitter spreads retries across time and reduces synchronized retry storms. It can produce a delay close to zero. A valid Retry-After delta or HTTP date on 429 or 503 is a minimum delay. Past dates have no remaining delay. Malformed or negative values fall back to jitter. Above the 24-hour scheduling horizon, the delivery becomes a non-replayable `retry_after_horizon` dead letter. Worker tasks never sleep for the backoff interval. [RFC 9110 Retry-After](https://www.rfc-editor.org/rfc/rfc9110.html#name-retry-after)

## Scheduler and Redis outage

```mermaid
sequenceDiagram
  participant W as Worker
  participant D as PostgreSQL
  participant S as Relay scheduler
  participant R as Redis
  W->>D: Commit attempt and RETRY_SCHEDULED
  W->>R: Acknowledge earlier notification
  Note over R: Redis goes offline
  S->>D: Lock due row and commit PENDING plus new outbox
  S--xR: Publication unavailable
  S->>D: Leave outbox retryable
  Note over R: Redis returns
  S->>R: Publish current generation
```

The relay calls the database scheduler before contacting Redis. Scheduler instances use ordered, bounded `FOR UPDATE SKIP LOCKED` claims. State and publication insertion share the transaction. Outbox leases handle unsuccessful publication and the existing reconciler repairs notification loss after successful publication. [Scheduler](../backend/app/delivery/scheduler.py) · [Dispatch](../backend/app/delivery/dispatch.py)

## Dead letters and replay

```mermaid
flowchart LR
  F[Terminal failure] --> D[PostgreSQL dead letter and attempts]
  D --> I[Producer inspects failure]
  I --> V[Authorize and recheck destination]
  V --> A[Commit audit plus fresh generation and outbox]
  A --> P[Same job becomes pending]
```

Dead-letter eligibility is recorded by terminal reason. Observed HTTP failures and exhausted budgets can be replayed if the endpoint remains active, matches the historical URL, and is allowed by the API and worker demo configuration. Security denials, invalid routing, TLS failures and Retry-After horizon denials are ineligible. Listing exposes reason eligibility, while the replay endpoint checks current destination policy. Delivery and event UUIDs remain stable. Lifetime attempt numbers continue increasing. Only the generation-local counter resets. A replay generation uses the original snapshotted budget. Outbox publication generations also advance on automatic retries and notification repair, so the two generation numbers carry different meanings.

Replay requires a key scoped to the delivery. Repeating the key returns the original audit even after the job succeeds. Concurrent requests with different keys serialize on the job row and conflicting states return 409. The audit records the credential UUID, never the raw credential, plus the previous reason, count, budget, and publication. [Replay API](../backend/app/api/deliveries.py)

An HTTP success can precede a crash that prevents database finalization. A later owner can send the same event again. Consumer deduplication uses the stable event ID and must commit with the business effect. Neither scheduling retries nor replay provides exactly-once HTTP delivery.

A limiter denial uses the same durable scheduler without completing or starting an HTTP attempt. Workers record a separate deferral reason and counter. HMAC authenticates each actual send, while the receiver's atomic business-effect ledger still handles duplicate delivery. [Rate limiting](rate-limiting.md) · [Signing](security.md)
