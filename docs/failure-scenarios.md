# Ingestion failure scenarios

## Concurrent duplicate submissions

```mermaid
sequenceDiagram
  participant A as Request A
  participant D as PostgreSQL unique index
  participant B as Request B
  A->>D: INSERT producer and key
  B->>D: INSERT same producer and key
  Note over D,B: B waits for A's transaction
  A->>D: Insert jobs and outbox, then commit
  D-->>B: ON CONFLICT DO NOTHING
  B->>D: SELECT with a fresh Read Committed snapshot
  D-->>B: Committed event and its fingerprint
  Note over B: Return original acceptance or 409
```

The first transaction to commit an event under the producer/key pair determines the accepted fingerprint. If the first writer rolls back, a waiting request can insert and become the winner. A second command reads the committed row after a losing `ON CONFLICT DO NOTHING` insert, even if the winning transaction was absent from the insert's snapshot. [PostgreSQL Read Committed documentation](https://www.postgresql.org/docs/16/transaction-iso.html#XACT-READ-COMMITTED)

Canonicalization recursively sorts JSON object keys and emits compact UTF-8 without ASCII escapes. It preserves array order and performs no Unicode normalization. Numbers follow Python's parsed integer and float representation, so `1` and `1.0` differ, while equivalent float spellings can normalize to the same representation. Standard JSON decoding keeps the last value for duplicate members. Avoid duplicate keys and use strings for values requiring exact arbitrary decimal precision. The fingerprint is SHA-256 over the validated case-sensitive event type, a newline, and the canonical data bytes. The canonical payload limit is 64 KiB and the event request body limit is 128 KiB.

## Failed or uncertain commit

A trigger in the integration suite fails the second outbox insert after the event, delivery jobs, and first outbox insert have taken place. The API returns a sanitized HTTP 500 and the transaction rolls back all of those writes. The same key succeeds after the trigger is removed.

Known database connectivity failures return 503. A producer that loses the response should retry using the **same** idempotency key and request. If the first commit succeeded, the API returns its acceptance. If it rolled back, a retry can create the event.

## Redis outage

```mermaid
sequenceDiagram
  participant P as Producer
  participant A as Ingestion API
  participant D as PostgreSQL
  participant R as Redis offline
  P->>A: POST event
  A->>D: Commit event, jobs and pending outbox
  A-->>P: HTTP 202
  Note over R: No broker call on the ingestion path
```

`/ready/ingestion` remains 200 with PostgreSQL available and the schema applied. `/ready` reports Redis unavailable and returns 503. Pending outbox rows stay in PostgreSQL. The relay reschedules failed publications and resumes when Redis recovers. See the [repeatable outage procedure](testing.md).

## Background process failures

| Interruption | Durable result and recovery |
| --- | --- |
| Relay stops after claim or XADD | The publication lease expires. A replacement relay can publish again. Duplicate entries still refer to one job. |
| Worker stops before the attempt transaction | The job lease expires. A replacement worker can start the first attempt. |
| Worker stops during HTTP or before finalization | The open attempt becomes `UNKNOWN` on reclaim. Another send may occur within the attempt budget. |
| Worker stops after finalization | A pending notification can be reclaimed and acknowledged from the terminal job state. |
| PostgreSQL finalization fails | The worker leaves the entry pending and the job recoverable after lease expiry. |
| Redis loses the stream | The group can be initialized again. The reconciler adds a generation for eligible PostgreSQL jobs whose previous notification is missing. |

[Full delivery and acknowledgment semantics](delivery.md)

## Retry and replay failures

A future retry survives worker and relay restarts because the attempt and timestamp have already committed. Duplicate Redis messages cannot advance this timestamp. A database failure while scheduling rolls back both the job transition and outbox insert. Scheduler instances compete for due rows through row locks and a unique outbox generation. If Redis is unavailable, the relay leaves the outbox retryable and publishes it after Redis recovers. [Retry outage and replay diagrams](delivery-guarantees.md)

## Limiter unavailable

```mermaid
sequenceDiagram
  participant W as Worker
  participant R as Redis
  participant P as PostgreSQL
  W--xR: Atomic token acquisition unavailable
  W->>P: Commit limiter deferral without starting attempt
  Note over P: Due work retains a durable outbox path
  W->>R: Acquire after Redis returns
  W->>P: Commit started signed attempt
```

Even if acknowledgment fails during the outage, the old notification is redundant once the PostgreSQL deferral commits. An unsigned endpoint or unreadable signing key cannot send. [Security and rotation](security.md)
