# Testing durable ingestion

## Automated checks

```sh
make install lint test
docker compose config --quiet
docker compose --profile test config --quiet
make integration
```

Unit tests cover validation, fingerprints, key verification, query predicates and database error classification. The integration suite creates and migrates a fresh database per ingestion case on the Compose test PostgreSQL server. A host invocation requires a disposable PostgreSQL instance whose test role can create databases, and a live Redis instance for the original infrastructure readiness test.

```sh
cd backend
DATABASE_URL='postgresql+asyncpg://webhook_test:test@127.0.0.1/test' \
REDIS_URL='redis://127.0.0.1:6379/0' python3.12 -m pytest
```

The concurrency case uses independent HTTP requests and a PostgreSQL advisory lock to hold the first write open. It checks `pg_stat_activity` for a contender waiting on the unique insert before releasing the winner. Another case induces a real PostgreSQL exception on the second outbox insert and checks rollback. There are no HTTP-accessible fault injection endpoints.

## Repeatable demo

Export the same `ADMIN_API_KEY` used by the API and run `python3.12 scripts/demo_milestone_2.py` from the repository root. The script provisions its own producer, endpoints and subscriptions each run. It asserts one event and two pending jobs for the first key, HTTP 409 for a conflicting request, and one shared event ID across 20 concurrent requests for a second key. Both successful submissions remain visible through the API. It leaves the demo data in PostgreSQL.

With Compose, stop only Redis and repeat the demo:

```sh
docker compose stop redis
curl -fsS http://127.0.0.1:8000/ready/ingestion
curl -sS -i http://127.0.0.1:8000/ready
python3.12 scripts/demo_milestone_2.py --expect-redis-down
docker compose start redis
```

For the producer UUID printed by the script, inspect pending outbox rows. Replace the UUID placeholder and adapt the database connection if using custom Compose settings.

```sh
docker compose exec postgres psql -U webhook -d webhook -c "
  SELECT j.status, o.publication_status, o.generation, count(*)
  FROM delivery_jobs j JOIN outbox o ON o.delivery_id = j.id
  WHERE j.producer_id = '<demo producer UUID>'
  GROUP BY j.status, o.publication_status, o.generation;"
```

Expect four generation-zero rows in the pending delivery and publication states for that producer. A restart of the API process preserves the accepted events and jobs. See [failure scenarios](failure-scenarios.md) for the transaction and retry semantics.

## Milestone 3 delivery and recovery

Run `make delivery-up` using an exported admin key, install the development tools with `make install`, and run `python3.12 scripts/demo_milestone_3.py`. It asserts one real HTTP 204 success and one HTTP 503 terminal failure through the API. It leaves the generated jobs and attempts available for inspection. View worker and relay readiness with `docker compose --profile delivery ps`.

With the delivery profile running, stop Redis. Start the demo in one terminal while Redis is down. The script prints the accepted event before waiting for its deliveries. Use another terminal to verify the ingestion probe returns 200 and the infrastructure probe returns 503, then start Redis before the demo's 30-second deadline. Watch the same jobs reach terminal states through the API.

```sh
docker compose stop redis
# Start the demo in a separate terminal while Redis is stopped.
curl -fsS http://127.0.0.1:8000/ready/ingestion
curl -sS -i http://127.0.0.1:8000/ready
docker compose start redis
```

The live automated suite uses disposable PostgreSQL databases, test-specific Redis keys, and real ephemeral loopback HTTP listeners. It tests crash boundaries by stopping the operation at the relevant commit point and expiring the corresponding lease. It also deletes isolated Redis streams, injects a PostgreSQL completion failure, and checks duplicate suppression, stale ownership fencing, timeout, redirect, connection loss, destination edits and graceful worker drain. [Integration suite](../backend/tests/test_delivery_live.py)

## Milestone 4 retry demo

With the delivery profile running and the existing admin key exported, run `python3.12 scripts/demo_milestone_4.py`. The script verifies transient and permanent statuses, Retry-After, exhaustion and replay against the API. For the outage demonstration, run it with `--outage`, stop Redis after the script prints `RETRY_SCHEDULED`, and restart Redis after the five-second retry becomes due. The delivery should finish using a new outbox generation. For scheduler races, rollback and stale messages, run `python -m pytest tests/test_retry_live.py -q` against disposable PostgreSQL and Redis.

## Milestone 5 signing and rate-limit demo

Install development dependencies, generate and retain a Fernet master key as shown in the README, then run `make delivery-up` and `python3.12 scripts/demo_milestone_5.py`. Stop Redis after `DEFERRED` to exercise the durable recovery path, then restart Redis before the demo times out. For tampering, key rotation, revocation, destination denial and limiter contention, run `python -m pytest tests/test_signing.py tests/test_security_live.py -q` from `backend/` with disposable PostgreSQL and Redis. Run `python -m pytest -s tests/benchmark_rate_limit.py` for the controlled benchmark.
