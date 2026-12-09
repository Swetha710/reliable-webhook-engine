# Delivery and recovery

The delivery engine operates an independent outbox relay and one or more asynchronous workers. PostgreSQL owns event, job, publication and attempt state. Redis distributes references to that state.

## Identities and stream operations

| Identity | Meaning |
| --- | --- |
| Event UUID | One immutable logical event, repeated in the webhook envelope and headers. |
| Delivery UUID | One job for that event and endpoint pair. |
| Outbox UUID and generation | One instruction to publish a reference to that delivery. |
| Redis entry ID | The broker offset created by one XADD. A retried publication can produce more than one offset for the same outbox UUID. |
| Attempt UUID and number | One durably authorized HTTP attempt per claim. Each new attempt has a new identifier and ordinal. |

The adapter uses `XADD` to publish the schema version, delivery UUID, outbox UUID, generation and a delivery correlation ID. `XGROUP CREATE ... 0-0 MKSTREAM` starts the group at the beginning so entries written before initialization remain eligible. A concurrent creator's `BUSYGROUP` is expected. `XREADGROUP` reads new group messages into the pending entries list. `XPENDING` inspects that list, `XAUTOCLAIM` transfers idle entries and `XACK` removes acknowledged entries from it. A malformed entry is logged by broker ID and acknowledged. A valid reference with no matching outbox identity is acknowledged after PostgreSQL verifies that absence. [Redis group initialization](https://redis.io/docs/latest/commands/xgroup-create/) · [Redis pending entry recovery](https://redis.io/docs/latest/commands/xautoclaim/)

No stream trimming or deletion runs automatically. Acknowledgment does not delete stream entries. Operators should budget retention until consumer-group-aware cleanup is implemented. Redis Streams are configured with AOF in Compose, and database reconciliation covers missing broker work.

## Three recovery mechanisms

1. **Publication lease.** Relays claim due outbox rows in bounded batches using `FOR UPDATE SKIP LOCKED` and commit a fresh token and lease. XADD runs after commit. The relay writes the stream ID and `PUBLISHED` only after Redis confirms the publish and the token and lease still match. A failed call returns the row to `PENDING` with a fixed publication delay when the relay still owns it. A crash after XADD can produce duplicate entries after the lease expires.
2. **Pending broker entry.** Each worker has a unique Redis group identity. The worker periodically reclaims idle entries in bounded batches, keeping the cursor between scans. The database still decides whether the job can be claimed. Notifications for actively leased jobs remain pending. Terminal jobs can acknowledge duplicate notifications without sending again.
3. **Lost notification.** The relay scans bounded sets of due `PENDING` and expired `PROCESSING` jobs. A job with an open latest publication remains on the relay's normal claim path. For an aged `PUBLISHED` generation, Redis is checked for the matching entry and whether it is unread or still pending in the group. Healthy entries suppress republishing. Missing entries lead to one new outbox generation after PostgreSQL rechecks eligibility and the observed generation under the job lock. The scan advances each checked job's next probe time and does not keep database locks while querying Redis. An orphan job with no outbox can receive generation zero.

## HTTP dispatch and acknowledgment

The worker reads at most its free concurrency slots and the configured batch size. It claims a job in PostgreSQL before deciding to dispatch, then atomically records a started attempt and renews the lease once at dispatch. The overall HTTP deadline and completion margin must fit inside that lease. The worker also subtracts elapsed start-transaction time from the available budget. HTTPX connection, read, write and pool timeouts bound phases. One client and connection pool are reused per process. The receiver response body is discarded, and redirects are disabled. [HTTPX timeout semantics](https://www.python-httpx.org/advanced/timeouts/)

An observed 2xx atomically records `SUCCEEDED` and `DELIVERED`. HTTP 2xx reflects transport acceptance. The receiver's downstream business effects have their own durability boundary. Transient HTTP or network failures can enter `RETRY_SCHEDULED`. Permanent failures and exhausted budgets enter `DEAD_LETTER`. The worker records no fabricated status for failures without a response. A dispatch canceled before sending because its budget expired is `INTERRUPTED`. An unfinished attempt found after lease expiry becomes `UNKNOWN` with no HTTP status or duration. Recovery may authorize another attempt if budget remains. See the [retry and replay policy](delivery-guarantees.md).

The receiver response, PostgreSQL commit, and XACK are separate operations. If a worker crashes after HTTP success and before commit, the next owner can send the event again. If it crashes after commit and before XACK, the next worker sees the durable terminal state and acknowledges without sending. Token and lease checks fence stale database writes, but they cannot withdraw an HTTP request already dispatched. Receivers should deduplicate business effects using the stable event identity. This is recoverable at-least-once processing.

SIGTERM and SIGINT stop new claims. In-flight tasks drain within their configured deadlines and clients close afterward. Entries read during shutdown remain pending for recovery.

## Destination and security policy

A new job stores the endpoint URL used when selecting its subscription. The worker requires the endpoint to be active and its current URL to equal the snapshot before opening the attempt. A job from revision `0001` has no trusted historical URL. The worker records `destination_snapshot_missing` for such jobs rather than guessing where to send. A changed URL produces `destination_changed`. An inactive endpoint produces `endpoint_inactive`. These all reach `DEAD_LETTER` without an HTTP attempt. Restoring the original active endpoint before the worker's check permits dispatch. The current request timeout and the job's snapshotted retry budget are used at dispatch. An HTTP request authorized before an endpoint patch may finish against its original URL.

Only `development` or `test` can explicitly enable demo mode. Dispatch requires a literal `http://127.0.0.1` URL with an explicit high port and exact allowlisted path. DNS, user information, fragments, queries, URL normalization aliases, redirects and environment proxies cannot select the destination. Use controlled receivers in an isolated process namespace. Any local service at an operator-approved URL is trusted by this demo. Request headers contain event, job and attempt IDs. Every actual HTTP request carries an HMAC signature. External dispatch still requires verified connection-time DNS pinning or independently enforced egress controls. [Security boundary](security.md)

## Configuration and health

Local containers share stream and group settings. For standalone processes, set the following environment values as needed. Durations are seconds unless marked milliseconds.

| Setting | Default and purpose |
| --- | --- |
| `DELIVERY_STREAM`, `DELIVERY_GROUP` | `webhooks:deliveries`, `webhook-workers`. |
| `DELIVERY_IDENTITY_PREFIX` | `webhook`. Each process appends its role and a random identity. |
| `DELIVERY_BATCH_SIZE`, `DELIVERY_CONCURRENCY`, `DELIVERY_READ_MS` | 16 maximum entries per read or relay claim, 8 active worker tasks, and 500 ms blocking read. |
| `DELIVERY_OUTBOX_LEASE`, `DELIVERY_PUBLICATION_RETRY`, `DELIVERY_POLL_INTERVAL` | 15-second publication lease, 3-second failed publication delay, and 0.5-second relay and dependency-error polling interval. |
| `DELIVERY_PROCESSING_LEASE`, `DELIVERY_LEASE_MARGIN` | 30-second job lease and 5-second completion margin. |
| `DELIVERY_HTTP_DEADLINE`, `DELIVERY_HTTP_CONNECT`, `DELIVERY_HTTP_POOL` | 10-second total cap, 2-second connection cap and 1-second pool cap. The endpoint may set a lower timeout. |
| `DELIVERY_PENDING_IDLE_MS`, `DELIVERY_PENDING_INTERVAL` | 35,000 ms minimum idle before transfer and 2 seconds between pending scans. |
| `DELIVERY_NOTIFICATION_GRACE`, `DELIVERY_RECOVERY_INTERVAL`, `DELIVERY_RECOVERY_BATCH_SIZE` | 60-second age before probing published work, 5 seconds between scans and up to 32 recovery candidates per pass. |
| `DELIVERY_DEMO_MODE`, `DELIVERY_DEMO_URLS` | Disabled and empty by default. Set mode to true and URLs to a JSON list of exact controlled destinations. |

Background processes write a local heartbeat with readiness, dependency failure or stop state. Compose polls it with `python -m app.delivery.health /tmp/webhook-worker.health` and the equivalent relay path. For multiple native processes of the same role, assign distinct paths using `--health-file`. A healthy heartbeat verifies recent process and dependency progress. It does not measure receiver availability or queue lag. Increase the probe's `--max-age` and Compose shutdown grace when deliberately increasing the maximum I/O or processing time.

[Stream adapter](../backend/app/delivery/streams.py) · [Relay and reconciliation](../backend/app/delivery/relay.py) · [Dispatch](../backend/app/delivery/dispatch.py) · [Process lifecycle](../backend/app/delivery/runtime.py)

## Demo receiver idempotency

The demo receiver checks that the envelope event ID agrees with the event ID header. In one SQLite transaction it inserts that ID into a primary-key ledger and applies the simulated effect only if the insert wins. A failing effect rolls back both writes. The Compose demo stores the ledger in the `receiver-data` volume. For a native receiver, `DEMO_RECEIVER_DB` controls the file path. The ledger is local to that receiver and models effects stored in the same database transaction. External effects would require their own idempotency mechanism.

The allowlisted `/lost-response` route commits before delaying the first response. A repeat returns promptly with no second effect. A worker killed after the commit can resend when its lease expires. A worker that stays alive and records a timeout follows the normal retry policy. [Audit and measurements](milestone-3-audit.md)

Bounded concurrency limits simultaneous work and connection use. A rate limiter constrains request starts over a time window. A fast receiver can see a high request rate even when concurrency stays below its cap. Milestone 5 uses both the concurrency bound and distributed token buckets. [Rate limiting](rate-limiting.md)
