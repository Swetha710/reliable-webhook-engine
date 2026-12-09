# Learning guide

| Concept | In plain language | Technical definition and implementation |
| --- | --- | --- |
| Producer identity | Each app gets its own key and sees only its own work. | A random bearer secret is checked against a stored SHA-256 digest in constant time. Database queries bind the authenticated UUID. [Authentication](../backend/app/api/dependencies.py) |
| Database migration | Every environment can build the same database from a checked-in history. | Alembic executes versioned PostgreSQL DDL and records the applied revision. [Initial migration](../backend/migrations/versions/0001_durable_event_ingestion_schema.py) |
| Immutability and JSONB | Accepted business data stays available in its original logical form. | JSONB holds the event document and public routes expose reads only. Canonical JSON supplies a stable fingerprint before storage. [Models](../backend/app/models.py) · [Validation](../backend/app/validation.py) |
| Fan-out | One event can create work for multiple receivers. | A set-based insert selects active, tenant-scoped exact subscriptions and creates one delivery per endpoint. [Repository](../backend/app/repositories.py) · [Ingestion service](../backend/app/ingestion.py) |
| Atomicity | Either all pieces of the event are recorded or the write is undone. | One transaction includes event, delivery and outbox statements. A commit precedes HTTP 202. [Ingestion service](../backend/app/ingestion.py) |
| Idempotency | Retrying the same request gets the same receipt. | A producer-scoped unique index chooses a writer. Losing inserts compare fingerprints after PostgreSQL commits the winner. [Ingestion service](../backend/app/ingestion.py) · [Concurrency tests](../backend/tests/test_ingestion_api.py) |
| Transactional outbox | The database saves the instruction to tell the relay later. | Generation-zero publication rows commit with their jobs. Separate state machines track publication and delivery. [Models](../backend/app/models.py) |
| Async I/O | A slow database operation can yield while another request runs. | SQLAlchemy's async pool and request-scoped sessions use asyncpg. Queries in one transaction remain sequential. [App lifecycle](../backend/app/main.py) |

## Interview practice

- What can go wrong if an API writes an event to PostgreSQL and immediately publishes to Redis before responding?
- Why does a losing `ON CONFLICT DO NOTHING` insert use a second statement to see the winner?
- Which operation decides the fan-out if a subscription changes concurrently with ingestion?
- What breaks if the uniqueness constraint covers delivery ID alone in the outbox?
- How would you preserve tenant isolation if a new delivery-writing process bypassed the API?
- What does HTTP 202 mean when PostgreSQL commits but the client's connection closes before it receives the response?

## From ingestion to delivery

| Concept | In plain language | Technical definition and implementation |
| --- | --- | --- |
| Lease and claim token | A process holds a time-limited reservation on a row. | Claims commit with expiry and a unique UUID. Final updates compare the current token and lease. [Relay](../backend/app/delivery/relay.py) · [Worker dispatch](../backend/app/delivery/dispatch.py) |
| Consumer group | Redis remembers which messages workers have taken and still need to acknowledge. | `XREADGROUP` advances the group and adds entries to a pending list. `XAUTOCLAIM` transfers idle entries. [Stream adapter](../backend/app/delivery/streams.py) |
| Bounded prefetch | A worker asks for more work when it has room. | Read count is the smaller of free task slots and batch size. The reusable HTTP client also bounds pooled connections. [Runtime](../backend/app/delivery/runtime.py) |
| Durable attempt | There is a record before a request can leave the process. | The attempt number and claim token commit before HTTP. An expired unfinished attempt is closed as unknown. [Dispatch](../backend/app/delivery/dispatch.py) |
| Reconciliation | Compare the delivery ledger to the queue and repair missing work. | Check the latest aged outbox generation against Redis then lock the job to enqueue a replacement. [Recovery](../backend/app/delivery/relay.py) |

- Why can a worker receive a Redis reference before the relay has marked it published?
- What is the difference between Redis pending ownership and PostgreSQL delivery ownership?
- Which crash window creates two HTTP sends even with correct claim token checks?
- How can a reconciliation pass distinguish an unread notification from a missing one?

## Retry and replay

- **Retry** is an automatic continuation with the remaining attempt budget. The worker writes a future timestamp and releases its claim. [Retry policy](../backend/app/delivery/retry.py)
- **Durable scheduling** converts due PostgreSQL rows into outbox publications in one transaction. [Scheduler](../backend/app/delivery/scheduler.py)
- **Replay** is an audited operator decision with a fresh generation and the same logical IDs. It preserves lifetime attempt history. [Replay API](../backend/app/api/deliveries.py)

## Signing and traffic control

- Hashing stores a verifier for producer credentials. Encryption lets trusted workers recover a signing secret. HMAC proves a holder of that secret produced the authenticated bytes. Integrity and authenticity leave payload confidentiality to the transport. [Signing](security.md)
- Authentication establishes producer identity. Authorization limits that producer to its own endpoint keys and jobs. A replay attack repeats a captured request. Manual replay authorizes a new attempt and leaves audit history. [Signing and rotation](security.md)
- A semaphore bounds concurrent work. A token bucket allows an accumulated burst but limits sustained starts. Lua makes the decision and debit indivisible in Redis. Fail-closed defers sends when shared state is unavailable, while fail-open would allow unregulated sends. [Rate limits](rate-limiting.md)
