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
