import asyncio
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
from alembic import command
from alembic.config import Config
from app.config import Settings
from app.ingestion import IdempotencyConflict, accept_event
from app.main import create_app
from app.models import Attempt, Credential, Delivery, Event, Outbox
from app.schemas import EventCreate
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient, Response
from sqlalchemy import func, inspect, select, text, update
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine
from sqlalchemy.pool import NullPool

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]

PREFIX = "/api/v1"
ADMIN_TOKEN = "test-admin-credential-with-32-characters"
ADMIN = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
PAYMENT = {"event_type": "payment.succeeded", "data": {"id": "PAY001", "amount": 100}}


def migrate(connection: Connection) -> None:
    config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
    config.attributes["connection"] = connection
    command.upgrade(config, "head")


@pytest_asyncio.fixture
async def settings() -> AsyncIterator[Settings]:
    """Use a fresh database with the real migration for every case."""
    base = make_url(os.environ["DATABASE_URL"])
    database = f"webhook_test_{uuid4().hex}"
    control = create_async_engine(base, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        async with control.connect() as connection:
            await connection.execute(text(f'CREATE DATABASE "{database}"'))
        url = base.set(database=database)
        engine = create_async_engine(url)
        try:
            async with engine.connect() as connection:
                await connection.run_sync(migrate)
        finally:
            await engine.dispose()
        yield Settings(
            database_url=url.render_as_string(hide_password=False),
            redis_url=os.environ["REDIS_URL"],
            admin_api_key=ADMIN_TOKEN,
            health_timeout_seconds=0.4,
        )
    finally:
        async with control.connect() as connection:
            await connection.execute(text(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)'))
        await control.dispose()


@dataclass
class Harness:
    app: FastAPI
    http: AsyncClient

    async def call(self, method: str, path: str, **kwargs) -> Response:
        return await self.http.request(method, PREFIX + path, **kwargs)

    async def producer(self, name: str = "PayFlow") -> tuple[dict, dict[str, str], dict]:
        response = await self.call("POST", "/producers", json={"name": name}, headers=ADMIN)
        assert response.status_code == 201, response.text
        producer = response.json()
        response = await self.call(
            "POST", f"/producers/{producer['id']}/credentials", json={}, headers=ADMIN
        )
        assert response.status_code == 201, response.text
        assert response.headers["Cache-Control"] == "no-store"
        issued = response.json()
        return producer, {"Authorization": f"Bearer {issued['api_key']}"}, issued

    async def endpoint(self, headers: dict, **options) -> dict:
        response = await self.call(
            "POST",
            "/endpoints",
            json={"name": "receiver", "url": "https://shop.example", **options},
            headers=headers,
        )
        assert response.status_code == 201, response.text
        return response.json()

    async def subscribe(
        self, headers: dict, endpoint: dict, event_type: str = "payment.succeeded", **options
    ) -> dict:
        response = await self.call(
            "POST",
            f"/endpoints/{endpoint['id']}/subscriptions",
            json={"event_type": event_type, **options},
            headers=headers,
        )
        assert response.status_code == 201, response.text
        return response.json()

    async def publish(
        self, headers: dict, key: str = "payment-1", event: dict | None = None
    ) -> Response:
        return await self.call(
            "POST",
            "/events",
            headers={**headers, "Idempotency-Key": key},
            json=PAYMENT if event is None else event,
        )

    async def counts(self) -> tuple[int, ...]:
        async with self.app.state.session_factory() as session:
            return tuple(
                [
                    await session.scalar(select(func.count()).select_from(model))
                    for model in (Event, Delivery, Outbox, Attempt)
                ]
            )


@pytest_asyncio.fixture
async def api(settings: Settings) -> AsyncIterator[Harness]:
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:
            yield Harness(app, http)


async def test_migration_and_api_credentials(api: Harness) -> None:
    async with api.app.state.engine.connect() as connection:
        names = await connection.run_sync(lambda sync: set(inspect(sync).get_table_names()))
        assert names == {
            "alembic_version",
            "producers",
            "producer_credentials",
            "endpoints",
            "subscriptions",
            "events",
            "delivery_jobs",
            "delivery_attempts",
            "outbox",
        }
        assert await connection.scalar(text("SELECT version_num FROM alembic_version")) == "0001"

    assert (await api.call("POST", "/producers", json={"name": "No admin"})).status_code == 401
    producer, headers, issued = await api.producer()
    assert "key_hash" not in issued
    assert (await api.call("GET", "/producers", headers=headers)).status_code == 401
    by_id = await api.call("GET", f"/producers/{producer['id']}", headers=ADMIN)
    assert by_id.json() == producer
    filtered = await api.call("GET", "/producers?is_active=true&limit=1", headers=ADMIN)
    assert filtered.json()["items"] == [producer]
    assert (await api.call("GET", "/events", headers=headers)).status_code == 200
    async with api.app.state.session_factory() as session:
        stored = await session.get(Credential, UUID(issued["id"]))
        assert stored.key_hash != issued["api_key"]
        assert len(stored.key_hash) == 64


async def test_reject_invalid_revoked_expired_and_inactive_credentials(api: Harness) -> None:
    response = await api.call("GET", "/events", headers={"Authorization": "Bearer invalid"})
    assert response.status_code == 401
    assert response.headers["WWW-Authenticate"] == "Bearer"
    producer, headers, issued = await api.producer()
    wrong = headers["Authorization"][:-1] + ("a" if headers["Authorization"][-1] != "a" else "b")
    assert (await api.call("GET", "/events", headers={"Authorization": wrong})).status_code == 401
    path = f"/producers/{producer['id']}/credentials/{issued['id']}/revoke"
    revoked = await api.call("POST", path, headers=ADMIN)
    assert revoked.status_code == 200
    assert revoked.json()["revoked_at"] and "api_key" not in revoked.json()
    assert (await api.call("POST", path, headers=ADMIN)).json() == revoked.json()
    assert (await api.publish(headers)).status_code == 401

    producer, headers, issued = await api.producer()
    async with api.app.state.session_factory.begin() as session:
        await session.execute(
            update(Credential)
            .where(Credential.id == UUID(issued["id"]))
            .values(expires_at=datetime.now(UTC) - timedelta(seconds=1))
        )
    assert (await api.publish(headers)).status_code == 401

    producer, headers, _ = await api.producer()
    patched = await api.call(
        "PATCH", f"/producers/{producer['id']}", headers=ADMIN, json={"is_active": False}
    )
    assert patched.status_code == 200 and not patched.json()["is_active"]
    assert (await api.publish(headers)).status_code == 403
    assert await api.counts() == (0, 0, 0, 0)


async def test_endpoint_config_and_subscription_management(api: Harness) -> None:
    _, headers, _ = await api.producer()
    invalid = await api.call(
        "POST",
        "/endpoints",
        headers=headers,
        json={"name": "bad", "url": "https://shop.example", "rate_limit_per_second": 0},
    )
    assert invalid.status_code == 422
    unsafe = await api.call(
        "POST", "/endpoints", headers=headers, json={"name": "bad", "url": "https://127.0.0.1"}
    )
    assert unsafe.status_code == 422
    endpoint = await api.endpoint(headers)
    assert "signing_secret_reference" not in endpoint
    path = f"/endpoints/{endpoint['id']}"
    assert (await api.call("GET", path, headers=headers)).json() == endpoint
    invalid_patch = await api.call(
        "PATCH", path, headers=headers, json={"max_retry_delay_seconds": 1}
    )
    assert invalid_patch.status_code == 422
    subscription = await api.subscribe(headers, endpoint)
    duplicates = await api.call(
        "POST", f"{path}/subscriptions", headers=headers, json={"event_type": "payment.succeeded"}
    )
    assert duplicates.status_code == 409
    assert (await api.call("GET", f"{path}/subscriptions", headers=headers)).json()["items"] == [
        subscription
    ]
    deleted = await api.call(
        "DELETE", f"{path}/subscriptions/{subscription['id']}", headers=headers
    )
    assert deleted.status_code == 204
    await api.subscribe(headers, endpoint)
    updated_endpoint = await api.call("PATCH", path, headers=headers, json={"is_active": False})
    assert updated_endpoint.status_code == 200
    assert (await api.call("GET", "/endpoints?is_active=true", headers=headers)).json()[
        "items"
    ] == []


async def test_fanout_retrieval_filters_and_producer_isolation(api: Harness) -> None:
    producer, headers, _ = await api.producer()
    _, outsider, _ = await api.producer("Other")
    first = await api.endpoint(headers, name="ShopKart")
    second = await api.endpoint(headers, name="Accounting")
    unrelated = await api.endpoint(headers, name="Analytics")
    disabled = await api.endpoint(headers, is_active=False)
    inactive_subscription = await api.endpoint(headers)
    first_subscription = await api.subscribe(headers, first)
    await api.subscribe(headers, first, "payment.failed")
    await api.subscribe(headers, second)
    await api.subscribe(headers, unrelated, "order.created")
    await api.subscribe(headers, disabled)
    await api.subscribe(headers, inactive_subscription, is_active=False)
    await api.subscribe(outsider, await api.endpoint(outsider))

    response = await api.publish(headers)
    assert response.status_code == 202, response.text
    accepted = response.json()
    assert accepted["delivery_count"] == 2
    event_path = f"/events/{accepted['event_id']}"
    event = (await api.call("GET", event_path, headers=headers)).json()
    assert event["data"] == PAYMENT["data"]
    assert event["producer_id"] == producer["id"] and "payload_hash" not in event
    deliveries = (await api.call("GET", f"{event_path}/deliveries", headers=headers)).json()[
        "items"
    ]
    assert {job["endpoint_id"] for job in deliveries} == {first["id"], second["id"]}
    assert all(job["status"] == "PENDING" and job["attempt_count"] == 0 for job in deliveries)
    assert await api.counts() == (1, 2, 2, 0)
    async with api.app.state.session_factory() as session:
        rows = (await session.scalars(select(Outbox))).all()
        assert {str(row.delivery_id) for row in rows} == {job["id"] for job in deliveries}
        assert all(row.generation == 0 and row.publication_status == "PENDING" for row in rows)

    delivery_path = f"/deliveries/{deliveries[0]['id']}"
    assert (await api.call("GET", delivery_path, headers=headers)).json() == deliveries[0]
    assert (await api.call("GET", f"{delivery_path}/attempts", headers=headers)).json()[
        "items"
    ] == []
    all_deliveries = await api.call(
        "GET", f"/deliveries?status=PENDING&endpoint_id={first['id']}", headers=headers
    )
    assert [item["endpoint_id"] for item in all_deliveries.json()["items"]] == [first["id"]]

    endpoint_path = f"/endpoints/{first['id']}"
    for private_path in (
        event_path,
        f"{event_path}/deliveries",
        delivery_path,
        f"{delivery_path}/attempts",
        endpoint_path,
        f"{endpoint_path}/subscriptions",
    ):
        assert (await api.call("GET", private_path, headers=outsider)).status_code == 404
    assert (
        await api.call(
            "DELETE",
            f"{endpoint_path}/subscriptions/{first_subscription['id']}",
            headers=outsider,
        )
    ).status_code == 404
    assert not (await api.call("GET", "/events", headers=outsider)).json()["items"]
    assert not (await api.call("GET", "/deliveries", headers=outsider)).json()["items"]

    empty = await api.publish(headers, "empty", {"event_type": "shipment.delivered", "data": {}})
    assert empty.status_code == 202 and empty.json()["delivery_count"] == 0
    another = await api.publish(outsider)
    assert another.status_code == 202 and another.json()["event_id"] != accepted["event_id"]
    for offset, expected in enumerate([empty.json()["event_id"], accepted["event_id"]]):
        result = await api.call("GET", f"/events?limit=1&offset={offset}", headers=headers)
        assert [item["id"] for item in result.json()["items"]] == [expected]
    result = await api.call("GET", "/events?event_type=payment.succeeded", headers=headers)
    assert result.json()["items"] == [event]
    assert (await api.call("GET", "/events?limit=101", headers=headers)).status_code == 422


async def test_idempotency_keeps_original_targets_and_acceptance(api: Harness) -> None:
    _, headers, _ = await api.producer()
    await api.subscribe(headers, await api.endpoint(headers))
    first = await api.publish(headers)
    assert first.status_code == 202
    assert first.json()["delivery_count"] == 1
    await api.subscribe(headers, await api.endpoint(headers))
    repeated = await api.publish(
        headers, event={"event_type": "payment.succeeded", "data": {"amount": 100, "id": "PAY001"}}
    )
    assert repeated.status_code == 202 and repeated.json() == first.json()
    for different in (
        {"event_type": "payment.failed", "data": PAYMENT["data"]},
        {"event_type": "payment.succeeded", "data": {"amount": 99}},
    ):
        conflict = await api.publish(headers, event=different)
        assert conflict.status_code == 409
        assert conflict.json()["error"]["code"] == "idempotency_conflict"
    assert await api.counts() == (1, 1, 1, 0)
    assert (await api.publish(headers, "other")).status_code == 202


@pytest.mark.parametrize("key", [None, "", "contains space", "x" * 129, "-first"])
async def test_idempotency_header_validation(api: Harness, key: str | None) -> None:
    _, headers, _ = await api.producer()
    if key is not None:
        headers["Idempotency-Key"] = key
    response = await api.call("POST", "/events", headers=headers, json=PAYMENT)
    assert response.status_code == 422
    assert await api.counts() == (0, 0, 0, 0)


async def test_streamed_body_size_and_safe_errors(api: Harness) -> None:
    _, headers, _ = await api.producer()

    async def body():
        for _ in range(3):
            yield b" " * (64 * 1024)

    response = await api.call(
        "POST",
        "/events",
        content=body(),
        headers={**headers, "Idempotency-Key": "body", "Content-Type": "application/json"},
    )
    assert response.status_code == 413
    invalid = await api.publish(headers, event={"event_type": "sensitive*", "data": {}})
    assert invalid.status_code == 422 and "sensitive" not in invalid.text


async def test_outbox_insert_failure_rolls_back_and_retry_succeeds(api: Harness) -> None:
    _, headers, _ = await api.producer()
    for _ in range(2):
        await api.subscribe(headers, await api.endpoint(headers))
    async with api.app.state.engine.begin() as connection:
        await connection.execute(
            text("""
            CREATE FUNCTION fail_second_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF EXISTS (SELECT 1 FROM outbox) THEN
                    RAISE EXCEPTION 'injected sensitive SQL failure';
                END IF;
                RETURN NEW;
            END $$;
        """)
        )
        await connection.execute(
            text("""
            CREATE TRIGGER fail_outbox BEFORE INSERT ON outbox
            FOR EACH ROW EXECUTE FUNCTION fail_second_outbox();
        """)
        )
    failed = await api.publish(headers)
    assert failed.status_code == 500 and "injected" not in failed.text
    assert await api.counts() == (0, 0, 0, 0)
    async with api.app.state.engine.begin() as connection:
        await connection.execute(text("DROP TRIGGER fail_outbox ON outbox"))
    retried = await api.publish(headers)
    assert retried.status_code == 202
    assert await api.counts() == (1, 2, 2, 0)


async def wait_for_insert_lock(connection: AsyncConnection, event: str) -> None:
    query = text("""
        SELECT EXISTS (
            SELECT 1 FROM pg_stat_activity
            WHERE datname = current_database() AND wait_event = :event
              AND query LIKE 'INSERT INTO events%'
        )
    """).bindparams(event=event)
    async with asyncio.timeout(8):
        for _ in range(800):
            if await connection.scalar(query):
                return
            await connection.rollback()  # Refresh the activity snapshot.
            await asyncio.sleep(0.01)
    raise AssertionError(f"No event INSERT was waiting on {event}")


@pytest.mark.parametrize("conflicting", [False, True])
async def test_concurrent_requests_contend_on_the_unique_index(
    api: Harness, conflicting: bool
) -> None:
    _, headers, _ = await api.producer()
    for _ in range(2):
        await api.subscribe(headers, await api.endpoint(headers))
    async with api.app.state.engine.begin() as connection:
        await connection.execute(
            text("""
            CREATE FUNCTION hold_event_insert() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock(736243);
                RETURN NEW;
            END $$;
        """)
        )
        await connection.execute(
            text("""
            CREATE TRIGGER hold_event AFTER INSERT ON events
            FOR EACH ROW EXECUTE FUNCTION hold_event_insert();
        """)
        )

    different = {"event_type": "payment.failed", "data": {}}
    async with (
        asyncio.TaskGroup() as tasks,
        api.app.state.engine.connect() as gate,
        api.app.state.engine.connect() as observer,
    ):
        await gate.execute(text("SELECT pg_advisory_lock(736243)"))
        try:
            winner = tasks.create_task(api.publish(headers))
            await wait_for_insert_lock(observer, "advisory")
            contenders = [
                tasks.create_task(api.publish(headers, event=different if conflicting else PAYMENT))
                for _ in range(19)
            ]
            await observer.rollback()
            await wait_for_insert_lock(observer, "transactionid")
        finally:
            await gate.execute(text("SELECT pg_advisory_unlock(736243)"))
    assert winner.result().status_code == 202
    if conflicting:
        assert {request.result().status_code for request in contenders} == {409}
    else:
        assert all(request.result().status_code == 202 for request in contenders)
        assert all(request.result().json() == winner.result().json() for request in contenders)
    assert await api.counts() == (1, 2, 2, 0)


async def test_database_rejects_cross_tenant_delivery(api: Harness) -> None:
    producer, headers, _ = await api.producer()
    _, outsider, _ = await api.producer("Other")
    endpoint = await api.endpoint(outsider)
    accepted = await api.publish(headers)
    with pytest.raises(IntegrityError):
        async with api.app.state.session_factory.begin() as session:
            session.add(
                Delivery(
                    producer_id=UUID(producer["id"]),
                    event_id=UUID(accepted.json()["event_id"]),
                    endpoint_id=UUID(endpoint["id"]),
                )
            )
    assert await api.counts() == (1, 0, 0, 0)


async def test_redis_unavailable_and_restart_preserves_pending_work(
    api: Harness, settings: Settings
) -> None:
    _, headers, _ = await api.producer()
    await api.subscribe(headers, await api.endpoint(headers))
    outage_app = create_app(settings.model_copy(update={"redis_url": "redis://127.0.0.1:1/0"}))
    async with outage_app.router.lifespan_context(outage_app):
        async with AsyncClient(
            transport=ASGITransport(app=outage_app), base_url="http://outage"
        ) as http:
            assert (await http.get("/ready")).status_code == 503
            assert (await http.get("/ready/ingestion")).status_code == 200
            received = await Harness(outage_app, http).publish(headers)
            assert received.status_code == 202
    restarted = create_app(settings)
    async with restarted.router.lifespan_context(restarted):
        async with AsyncClient(
            transport=ASGITransport(app=restarted), base_url="http://restarted"
        ) as http:
            delivery_list = await http.get(
                f"{PREFIX}/events/{received.json()['event_id']}/deliveries", headers=headers
            )
            assert delivery_list.status_code == 200
            assert delivery_list.json()["items"][0]["status"] == "PENDING"
            assert await Harness(restarted, http).counts() == (1, 1, 1, 0)
            async with restarted.state.session_factory() as session:
                assert await session.scalar(select(Outbox.publication_status)) == "PENDING"


async def test_postgres_unavailable_returns_sanitized_503(api: Harness, settings: Settings) -> None:
    _, headers, _ = await api.producer()
    app = create_app(
        settings.model_copy(
            update={"database_url": "postgresql+asyncpg://hidden:sensitive@127.0.0.1:1/postgres"}
        )
    )
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://outage") as http:
            assert (await http.get("/ready/ingestion")).status_code == 503
            result = await Harness(app, http).publish(headers)
            assert result.status_code == 503
            assert result.json()["error"]["code"] == "database_unavailable"
            assert "sensitive" not in result.text


async def test_same_session_remains_usable_after_idempotency_conflict(api: Harness) -> None:
    producer, _, _ = await api.producer()
    producer_id = UUID(producer["id"])
    event = EventCreate.model_validate(PAYMENT)
    mismatch = EventCreate(event_type="payment.failed", data={})
    async with api.app.state.session_factory() as session:
        accepted = await accept_event(session, producer_id, "key", event)
        repeated = await accept_event(session, producer_id, "key", event)
        assert repeated == accepted
        with pytest.raises(IdempotencyConflict):
            await accept_event(session, producer_id, "key", mismatch)
        after_conflict = await accept_event(session, producer_id, "new-key", event)
        assert after_conflict.event_id != accepted.event_id
    assert await api.counts() == (2, 0, 0, 0)


async def test_outbox_generations_enforce_uniqueness_without_blocking_republication(
    api: Harness,
) -> None:
    _, headers, _ = await api.producer()
    await api.subscribe(headers, await api.endpoint(headers))
    accepted = await api.publish(headers)
    assert accepted.status_code == 202
    async with api.app.state.session_factory() as session:
        delivery_id = await session.scalar(select(Delivery.id))
    with pytest.raises(IntegrityError):
        async with api.app.state.session_factory.begin() as session:
            session.add(Outbox(delivery_id=delivery_id, generation=0))
    async with api.app.state.session_factory.begin() as session:
        session.add(Outbox(delivery_id=delivery_id, generation=1))
    assert await api.counts() == (1, 1, 2, 0)
