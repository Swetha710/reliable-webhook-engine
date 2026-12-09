import asyncio
import json
import time
from uuid import UUID, uuid4

import httpx
import pytest
from app.delivery.demo_receiver import create_receiver
from app.delivery.dispatch import Claim, defer_rate_limit
from app.delivery.limits import Bucket, acquire
from app.delivery.scheduler import schedule_due
from app.delivery.streams import Reference
from app.ingestion import accept_event
from app.main import create_app
from app.models import Delivery, Outbox, SigningKey
from app.schemas import EventCreate
from app.signing import signed_headers
from audit_support import ledger_counts, loopback
from redis.asyncio import Redis
from sqlalchemy import func, select, update
from test_delivery_live import Rig, receiver  # noqa: F401
from test_delivery_live import rig as fixture_rig
from test_ingestion_api import Harness

rig = fixture_rig
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def add_event(rig: Rig, job_id: UUID) -> UUID:
    job = await rig.job(job_id)
    async with rig.sessions() as session:
        result = await accept_event(
            session,
            job.producer_id,
            uuid4().hex,
            EventCreate(event_type="demo.published", data={"demo": True}),
        )
        return await session.scalar(select(Delivery.id).where(Delivery.event_id == result.event_id))


async def test_signed_http_rotation_revocation_and_deduplication(rig: Rig, tmp_path):
    path = tmp_path / "ledger.sqlite3"
    async with loopback(create_receiver(path, lookup=rig.key_lookup())) as base:
        url = f"{base}/webhook"
        rig.config.delivery_demo_urls.add(url)
        from pydantic import SecretStr

        cfg = rig.config.model_copy(
            update={
                "admin_api_key": SecretStr("test-admin-credential-with-32-characters"),
                "development_endpoint_hosts": {"127.0.0.1"},
            }
        )
        app = create_app(cfg)
        async with (
            app.router.lifespan_context(app),
            httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as http,
            httpx.AsyncClient(base_url=base, trust_env=False) as receiver_http,
        ):
            api = Harness(app, http)
            producer, auth, _ = await api.producer()
            _, alien, _ = await api.producer("alien")
            endpoint = await api.endpoint(auth, url=url, rate_limit_per_second=10000)
            await api.subscribe(auth, endpoint)
            keys = f"/endpoints/{endpoint['id']}/signing-keys"
            assert (await api.call("POST", keys, headers=alien)).status_code == 404

            async def provision():
                response = await api.call("POST", keys, headers=auth)
                assert (
                    response.status_code == 201 and response.headers["cache-control"] == "no-store"
                )
                return response.json()

            async def activate(key):
                return await api.call("POST", f"{keys}/{key['id']}/activate", headers=auth)

            old, new = await provision(), await provision()
            assert (await api.call("GET", keys, headers=alien)).status_code == 404
            assert (
                await api.call("DELETE", f"{keys}/{old['id']}", headers=alien)
            ).status_code == 404
            assert len(old["secret"]) == 64 and old["secret"] != new["secret"]
            assert (await activate(old)).status_code == 200
            async with rig.sessions() as session:
                stored = await session.get(SigningKey, UUID(old["id"]))
                assert bytes.fromhex(old["secret"]) not in stored.encrypted_secret
            receipt = (await api.publish(auth)).json()
            await rig.relay()
            (message,) = await rig.read()
            results = await asyncio.gather(rig.process(message), activate(new))
            assert results[1].status_code == 200
            assert (
                await rig.job(Reference.parse(message.fields).delivery_id)
            ).status == "DELIVERED"
            assert ledger_counts(path) == (1, 1, 0)

            body = json.dumps({"id": receipt["event_id"], "data": {"demo": True}}).encode()
            identities = (
                receipt["event_id"],
                uuid4(),
                uuid4(),
                old["id"],
                producer["id"],
                endpoint["id"],
            )
            secret = bytes.fromhex(old["secret"])
            headers = signed_headers(secret, identities, body)
            assert (
                await receiver_http.post("/webhook", content=body, headers=headers)
            ).status_code == 204
            assert (
                await receiver_http.post("/webhook", content=body + b" ", headers=headers)
            ).status_code == 401
            expired = signed_headers(secret, identities, body, int(time.time()) - 301)
            assert (
                await receiver_http.post("/webhook", content=body, headers=expired)
            ).status_code == 401
            assert ledger_counts(path) == (1, 1, 0)
            assert (
                await api.call("DELETE", f"{keys}/{old['id']}", headers=auth)
            ).status_code == 200
            assert (
                await receiver_http.post("/webhook", content=body, headers=headers)
            ).status_code == 401
            listed = await api.call("GET", keys, headers=auth)
            assert all("secret" not in item for item in listed.json()["items"])


async def test_concurrent_tokens_are_atomic_and_hierarchy_does_not_debit_denied_buckets(rig: Rig):
    base = rig.queue.stream
    endpoint = Bucket(f"{base}:bucket:endpoint", 0.01, 2)
    sibling = Bucket(f"{base}:bucket:sibling", 0.01, 2)
    global_limit = Bucket(f"{base}:bucket:global", 0.01, 1)
    other = Redis.from_url(str(rig.config.redis_url))
    try:
        delays = await asyncio.gather(
            *(
                acquire(other if n % 2 else rig.queue.client, [endpoint, global_limit])
                for n in range(12)
            )
        )
        assert delays.count(0) == 1
        assert all(delay > 0 for delay in delays if delay != 0)
        assert await acquire(other, [sibling, global_limit]) > 0
        assert await acquire(other, [sibling]) == 0
        balance = float(await rig.queue.client.hget(endpoint.key, "tokens"))
        assert 0 <= balance < 0.1
        await rig.queue.client.hset(
            endpoint.key,
            mapping={
                "tokens": "0.25",
                "at": f"{time.time() - 25:.6f}",
            },
        )
        delay = await acquire(other, [endpoint])
        assert 48 <= delay <= 52
        assert await rig.queue.client.pttl(endpoint.key) > 190000
    finally:
        await other.aclose()
        await rig.queue.client.delete(endpoint.key, sibling.key, global_limit.key)


async def test_denial_and_limiter_disconnect_defer_without_attempts(rig: Rig, monkeypatch):
    import app.delivery.dispatch as dispatch

    first, _ = await rig.ingest(rate_limit_per_second=1, burst_capacity=1)
    second = await add_event(rig, first)
    await rig.relay()
    messages = await rig.read(2)
    for message in messages:
        await rig.process(message)
    jobs = [await rig.job(first), await rig.job(second)]
    delayed = next(job for job in jobs if job.status == "RETRY_SCHEDULED")
    assert (delayed.attempt_count, delayed.deferral_reason, delayed.rate_limit_deferrals) == (
        0,
        "rate_limited",
        1,
    )
    assert await rig.attempts(delayed.id) == []
    assert len(rig.receiver.hits) == 1
    stale = next(
        message for message in messages if Reference.parse(message.fields).delivery_id == delayed.id
    )
    await rig.process(stale)
    assert await rig.attempts(delayed.id) == []
    from app.delivery.limits import acquire as real_acquire

    offline = Redis.from_url("redis://127.0.0.1:1/0", socket_connect_timeout=0.1)

    async def unavailable(_client, buckets):
        return await real_acquire(offline, buckets)

    async def make_due():
        async with rig.sessions.begin() as session:
            await session.execute(
                update(Delivery).where(Delivery.id == delayed.id).values(next_attempt_at=func.now())
            )
        assert sorted(
            await asyncio.gather(
                schedule_due(rig.sessions, 2),
                schedule_due(rig.sessions, 2),
            )
        ) == [0, 1]
        await rig.relay()
        (item,) = await rig.read()
        return item

    try:
        with monkeypatch.context() as patch:
            patch.setattr(dispatch, "acquire", unavailable)
            await rig.process(await make_due())
    finally:
        await offline.aclose()
    assert (await rig.job(delayed.id)).deferral_reason == "limiter_unavailable"
    assert await rig.attempts(delayed.id) == []
    await asyncio.sleep(1.05)
    message = await make_due()
    await rig.process(message)
    assert (await rig.job(delayed.id)).status == "DELIVERED"
    assert len(await rig.attempts(delayed.id)) == 1
    assert not await defer_rate_limit(rig.sessions, Claim(delayed.id, uuid4()), 1, "rate_limited")
    async with rig.sessions() as session:
        assert (
            await session.scalar(
                select(func.count()).select_from(Outbox).where(Outbox.delivery_id == delayed.id)
            )
            == 3
        )


async def test_external_destination_never_reaches_resolver_or_transport(rig: Rig, monkeypatch):
    job, _ = await rig.ingest(url="https://rebind.example/webhook")
    rig.config.delivery_demo_urls.add("https://rebind.example/webhook")

    async def denied(*args, **kwargs):
        pytest.fail("External HTTP transport must be unreachable")

    monkeypatch.setattr(httpx.AsyncClient, "stream", denied)
    await rig.relay()
    (message,) = await rig.read()
    await rig.process(message)
    final = await rig.job(job)
    assert (final.status, final.last_error, final.attempt_count) == (
        "DEAD_LETTER",
        "destination_not_allowed",
        0,
    )


async def test_transport_guard_blocks_dns_and_non_loopback_representations(rig: Rig, monkeypatch):
    import socket

    from app.delivery.runtime import make_http_client

    def rebound(*args, **kwargs):
        pytest.fail("Rejected URL must not reach DNS")

    monkeypatch.setattr(socket, "getaddrinfo", rebound)
    async with make_http_client(rig.config) as http:
        for url in (
            "https://rebind.example/webhook",
            "http://[::1]:9081/webhook",
            "http://[::ffff:127.0.0.1]:9081/webhook",
            "http://127.0.0.2:9081/webhook",
            "http://0.0.0.0:9081/webhook",
            "https://192.0.2.1/webhook",
        ):
            with pytest.raises(httpx.UnsupportedProtocol):
                await http.post(url)


async def test_revoked_signer_cannot_start_an_attempt(rig: Rig):
    job, endpoint = await rig.ingest()
    async with rig.sessions.begin() as session:
        await session.execute(
            update(SigningKey)
            .where(SigningKey.endpoint_id == endpoint)
            .values(
                revoked_at=func.now(),
                is_current=False,
            )
        )
    await rig.relay()
    (message,) = await rig.read()
    await rig.process(message)
    blocked = await rig.job(job)
    assert (blocked.last_error, blocked.attempt_count) == ("signing_key_unavailable", 0)
    assert rig.receiver.hits == []


async def test_upgrade_populated_0003_database_keeps_endpoint_unsigned(settings):
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import text
    from sqlalchemy.engine import make_url
    from sqlalchemy.ext.asyncio import create_async_engine
    from sqlalchemy.pool import NullPool

    base = make_url(str(settings.database_url))
    name = f"webhook_upgrade_{uuid4().hex}"
    control = create_async_engine(base, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    target = create_async_engine(base.set(database=name))
    try:
        async with control.connect() as connection:
            await connection.execute(text(f'CREATE DATABASE "{name}"'))

        def upgrade(connection, revision):
            config = Config("alembic.ini")
            config.attributes["connection"] = connection
            command.upgrade(config, revision)

        async with target.connect() as connection:
            await connection.run_sync(upgrade, "0003")
        async with target.begin() as connection:
            producer = await connection.scalar(
                text("INSERT INTO producers(name) VALUES ('legacy') RETURNING id")
            )
            endpoint = await connection.scalar(
                text("""
                INSERT INTO endpoints(producer_id,name,url)
                VALUES (:producer,'legacy','http://127.0.0.1:9081/webhook') RETURNING id
            """),
                {"producer": producer},
            )
        async with target.connect() as connection:
            await connection.run_sync(upgrade, "head")
            assert (
                await connection.scalar(
                    text("SELECT name FROM endpoints WHERE id=:endpoint"),
                    {"endpoint": endpoint},
                )
                == "legacy"
            )
            assert await connection.scalar(text("SELECT count(*) FROM endpoint_signing_keys")) == 0
    finally:
        await target.dispose()
        async with control.connect() as connection:
            await connection.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        await control.dispose()


async def test_redis_refill_caps_burst_and_backward_clock_does_not_mint_tokens(rig: Rig):
    bucket = Bucket(f"{rig.queue.stream}:capacity", 0.01, 3)
    redis = rig.queue.client
    try:
        await redis.hset(bucket.key, mapping={"tokens": 0, "at": time.time() - 400})
        results = await asyncio.gather(*(acquire(redis, [bucket]) for _ in range(8)))
        assert results.count(0) == 3
        await redis.hset(bucket.key, mapping={"tokens": 0, "at": time.time() + 10})
        assert await acquire(redis, [bucket]) >= 109
        assert float(await redis.hget(bucket.key, "tokens")) == 0
    finally:
        await redis.delete(bucket.key)
