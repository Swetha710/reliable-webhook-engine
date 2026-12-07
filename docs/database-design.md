# Database design

Alembic revision `0001` creates eight domain tables on PostgreSQL. The schema uses UUID identifiers, timezone-aware timestamps, database defaults, and foreign keys with PostgreSQL's default restrictive behavior. The API deactivates producers and endpoints and supports deleting subscriptions. Event and delivery history survive those operations.

```mermaid
erDiagram
  PRODUCERS ||--o{ PRODUCER_CREDENTIALS : authorizes
  PRODUCERS ||--o{ ENDPOINTS : owns
  PRODUCERS ||--o{ EVENTS : submits
  ENDPOINTS ||--o{ SUBSCRIPTIONS : subscribes
  EVENTS ||--o{ DELIVERY_JOBS : fans_out
  ENDPOINTS ||--o{ DELIVERY_JOBS : targets
  DELIVERY_JOBS ||--o{ DELIVERY_ATTEMPTS : records
  DELIVERY_JOBS ||--o{ OUTBOX : schedules
```

| Table | Purpose and integrity |
| --- | --- |
| `producers` | Administrative application identity and active flag. Duplicate display names are allowed. |
| `producer_credentials` | Unique random key identifier, SHA-256 digest, optional expiry and revocation timestamp. Checks constrain digest length and require revoked keys to be inactive. |
| `endpoints` | Producer-owned destination and future request policy. Checks bound rate, burst, attempts, timeout and retry delays. A nullable signing-secret reference is reserved and unused. |
| `subscriptions` | Unique endpoint and event-type pair. An inactive row does not match. |
| `events` | Immutable through the API, scoped by producer and idempotency key. JSONB stores object payloads. A SHA-256 fingerprint covers event type and canonicalized payload. |
| `delivery_jobs` | Unique event and endpoint pair. Composite foreign keys require event and endpoint ownership to agree with the job's producer. Status, attempt count, due time, lease and token support later processing. |
| `delivery_attempts` | Unique positive attempt number per job with nullable completion data. Checks enforce plausible status codes, duration and timestamp ordering. Ingestion creates zero attempt rows. |
| `outbox` | Independent publication status, attempts and lease. A unique delivery and generation pair permits one generation zero per delivery and leaves room for future republication. Ingestion creates generation zero in the same transaction as the job. |

The unique constraint enforces at most one initial outbox row per delivery. The ingestion transaction supplies the row for every delivery it creates. Direct administrative SQL should preserve that invariant. Publication and delivery transitions have independent state fields.

| Index or constraint index | Query supported |
| --- | --- |
| Credential identifier and producer | Point lookup for bearer auth and producer credential management. |
| Endpoint producer, creation time and ID | Tenant-scoped endpoint list. The producer and ID unique key supports the composite foreign key. |
| Active subscription type and endpoint | Fan-out from an exact event type to active subscriptions. The unique endpoint/type index also supports listing subscriptions for an endpoint. |
| Event producer, creation time and ID, with a second type-prefixed variant | Event listing and exact type filtering. Producer/key resolves idempotency and producer/ID supports the ownership foreign key. |
| Delivery producer with time/ID, status/time/ID and endpoint/time/ID variants | Tenant-scoped listing and its status or endpoint filters. The event/endpoint unique key supports lookup by event. |
| Partial delivery due-time and expired-lease indexes | Future scheduler scans pending or retry-scheduled rows and reclaim scans processing rows. |
| Attempt delivery and attempt number | Ordered history for one delivery. |
| Partial outbox due-time and expired-lease indexes | Future relay selects due pending work and reclaims expired processing claims. |

The snapshot at acceptance fixes the selected endpoint IDs. A later URL or policy update changes the endpoint's current configuration while leaving existing jobs attached to the same ID. Endpoint deactivation excludes future jobs while preserving pending rows. Before the relay and workers are enabled, define a durable policy for already pending work targeting disabled or changed endpoints. Existing jobs currently remain pending regardless of endpoint edits.

[SQLAlchemy model definitions](../backend/app/models.py) · [Alembic revision 0001](../backend/migrations/versions/0001_durable_event_ingestion_schema.py)
