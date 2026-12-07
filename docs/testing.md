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
