import asyncio
import socket
from collections.abc import AsyncIterator
from contextlib import nullcontext
from dataclasses import dataclass, field
from pathlib import Path
from uuid import UUID, uuid4

import pytest
import pytest_asyncio
import uvicorn
from app.config import Settings
from app.delivery.config import DeliverySettings
from app.delivery.dispatch import (
    Claim,
    Dispatch,
    claim_delivery,
    finish_attempt,
    process_message,
    send_http,
    start_attempt,
)
from app.delivery.health import Health
from app.delivery.relay import (
    claim_publications,
    finish_publication,
    recover_notifications,
    recovery_candidates,
    relay_once,
    schedule_recovery,
)
from app.delivery.runtime import make_http_client, run_worker
from app.delivery.streams import Message, RedisStreams, Reference
from app.ingestion import accept_event
from app.models import (
    Attempt,
    Credential,
    Delivery,
    Endpoint,
    Outbox,
    Producer,
    SigningKey,
    Subscription,
)
from app.schemas import EventCreate
from app.signing import new_secret, vault
from app.signing_keys import demo_lookup
from cryptography.fernet import Fernet
from fastapi import FastAPI, Request, Response
from pydantic import SecretStr
from redis.asyncio import Redis
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


@dataclass
class Receiver:
    base: str
    arrivals: asyncio.Queue = field(default_factory=asyncio.Queue)
    hits: list = field(default_factory=list)
    release: asyncio.Event = field(default_factory=asyncio.Event)
    active: int = 0
    peak: int = 0


@pytest_asyncio.fixture
async def receiver() -> AsyncIterator[Receiver]:
    app = FastAPI()
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        port = listener.getsockname()[1]
        state = Receiver(f"http://127.0.0.1:{port}")

        @app.post("/{mode}")
        async def receive(mode: str, request: Request) -> Response:
            hit = (mode, await request.json(), dict(request.headers))
            state.hits.append(hit)
            state.active += 1
            state.peak = max(state.peak, state.active)
            state.arrivals.put_nowait(hit)
            try:
                if mode in {"gate", "slow"}:
                    await state.release.wait()
                if mode == "redirect":
                    return Response(status_code=307, headers={"Location": "/webhook"})
                return Response(status_code=503 if mode == "failure" else 204)
            finally:
                state.active -= 1

        server = uvicorn.Server(
            uvicorn.Config(app, lifespan="off", access_log=False, log_level="error")
        )
        server.capture_signals = nullcontext
        async with asyncio.TaskGroup() as tasks:
            tasks.create_task(server.serve(sockets=[listener]))
            try:
                async with asyncio.timeout(5):
                    for _ in range(500):
                        if server.started:
                            break
                        await asyncio.sleep(0.01)
                assert server.started
                yield state
            finally:
                state.release.set()
                server.should_exit = True


@dataclass
class Rig:
    sessions: async_sessionmaker[AsyncSession]
    queue: RedisStreams
    config: DeliverySettings
    receiver: Receiver

    def key_lookup(self):
        return demo_lookup(self.sessions, self.config.signing_master_key)

    async def ingest(self, mode: str = "webhook", **options) -> tuple[UUID, UUID]:
        options.setdefault("rate_limit_per_second", 10000)
        url = options.pop("url", f"{self.receiver.base}/{mode}")
        async with self.sessions.begin() as session:
            producer = Producer(name="demo")
            session.add(producer)
            await session.flush()
            endpoint = Endpoint(producer_id=producer.id, name="loopback", url=url, **options)
            session.add(endpoint)
            await session.flush()
            session.add(Subscription(endpoint_id=endpoint.id, event_type="demo.published"))
            actor = Credential(
                producer_id=producer.id, key_identifier=uuid4().hex, key_hash="0" * 64
            )
            session.add(actor)
            await session.flush()
            key_id = uuid4()
            session.add(
                SigningKey(
                    id=key_id,
                    endpoint_id=endpoint.id,
                    version=1,
                    is_current=True,
                    activated_at=func.now(),
                    created_by=actor.id,
                    encrypted_secret=vault(
                        self.config.signing_master_key, key_id, endpoint.id, new_secret()
                    ),
                )
            )
        async with self.sessions() as session:
            receipt = await accept_event(
                session,
                producer.id,
                "unique-key",
                EventCreate(event_type="demo.published", data={"demo": True}),
            )
            assert receipt.delivery_count == 1
            job = await session.scalar(
                select(Delivery).where(Delivery.event_id == receipt.event_id)
            )
            return job.id, endpoint.id

    async def relay(self) -> None:
        assert await relay_once(self.sessions, self.queue, "relay", self.config)

    async def read(self, count: int = 1, consumer: str = "worker") -> list[Message]:
        await self.queue.initialize()
        return await self.queue.read(consumer, count, 20)

    async def process(self, message: Message, worker: str = "worker") -> None:
        async with make_http_client(self.config) as client:
            await process_message(self.sessions, self.queue, client, worker, self.config, message)

    async def job(self, job_id: UUID) -> Delivery:
        async with self.sessions() as session:
            return await session.get(Delivery, job_id)

    async def attempts(self, job_id: UUID) -> list[Attempt]:
        async with self.sessions() as session:
            return list(
                await session.scalars(
                    select(Attempt)
                    .where(Attempt.delivery_id == job_id)
                    .order_by(Attempt.attempt_number)
                )
            )

    async def expire(self, model: type[Delivery] | type[Outbox], row_id: UUID) -> None:
        async with self.sessions.begin() as session:
            await session.execute(
                update(model)
                .where(model.id == row_id)
                .values(lease_expires_at=func.clock_timestamp() - text("interval '1 second'"))
            )


@pytest_asyncio.fixture
async def rig(settings: Settings, receiver: Receiver) -> AsyncIterator[Rig]:
    engine = create_async_engine(str(settings.database_url), hide_parameters=True)
    redis = Redis.from_url(str(settings.redis_url), socket_timeout=2)
    queue = RedisStreams(redis, f"test:delivery:{uuid4().hex}", "test-workers")
    config = DeliverySettings(
        database_url=settings.database_url,
        redis_url=settings.redis_url,
        environment="test",
        signing_master_key=SecretStr(Fernet.generate_key().decode()),
        delivery_demo_mode=True,
        delivery_demo_urls={
            f"{receiver.base}/{mode}" for mode in ("webhook", "failure", "redirect", "slow", "gate")
        },
        delivery_concurrency=2,
        delivery_read_ms=20,
        delivery_lease_margin=0.2,
        delivery_processing_lease=5,
        delivery_http_deadline=1.5,
        delivery_pending_idle_ms=20,
        delivery_pending_interval=0.03,
        delivery_notification_grace=0.01,
        delivery_recovery_interval=0.01,
        delivery_publication_retry=0.02,
        delivery_poll_interval=0.02,
    )
    try:
        yield Rig(async_sessionmaker(engine, expire_on_commit=False), queue, config, receiver)
    finally:
        try:
            await redis.delete(queue.stream)
        finally:
            await queue.close()
            await engine.dispose()


async def test_stream_group_reads_existing_entries_and_reclaims_pending(rig: Rig) -> None:
    reference = Reference(uuid4(), uuid4(), 0)
    entry = await rig.queue.publish(reference)
    await asyncio.gather(rig.queue.initialize(), rig.queue.initialize())
    assert await rig.queue.available(entry, reference)
    (message,) = await rig.read()
    assert message.entry_id == entry
    assert Reference.parse(message.fields) == reference
    assert await rig.queue.pending_count() == 1
    assert await rig.queue.available(entry, reference)
    await asyncio.sleep(0.03)
    _, claimed = await rig.queue.reclaim("rescue", idle_ms=10, start="0-0", count=2)
    assert claimed == [message]
    await rig.queue.acknowledge(entry)
    assert await rig.queue.pending_count() == 0
    assert not await rig.queue.available(entry, reference)


async def test_poison_entries_are_discarded_without_touching_postgres(rig: Rig) -> None:
    await rig.queue.client.xadd(rig.queue.stream, {b"payload": b"\xff\x00"})
    (message,) = await rig.read()
    await rig.process(message)
    assert await rig.queue.pending_count() == 0
    assert rig.receiver.hits == []


async def test_relay_recovers_after_broker_outage(rig: Rig) -> None:
    job_id, _ = await rig.ingest()
    async with rig.sessions() as session:
        before = await session.scalar(select(Outbox))
    offline = RedisStreams(
        Redis.from_url("redis://127.0.0.1:1/0", socket_connect_timeout=0.1),
        rig.queue.stream,
        rig.queue.group,
    )
    try:
        assert not await relay_once(rig.sessions, offline, "relay", rig.config)
    finally:
        await offline.close()
    async with rig.sessions() as session:
        after = await session.get(Outbox, before.id)
        assert after.publication_status == "PENDING"
        assert after.publication_attempt_count == 1
        assert after.next_attempt_at > before.next_attempt_at
        assert after.stream_entry_id is None
    assert (await rig.job(job_id)).status == "PENDING"
    await asyncio.sleep(0.03)
    await rig.relay()
    assert len(await rig.read()) == 1


async def test_relays_claim_distinct_work_concurrently(rig: Rig) -> None:
    await rig.ingest()
    await rig.ingest()
    one, two = await asyncio.gather(
        claim_publications(rig.sessions, "relay-1", 1, 10),
        claim_publications(rig.sessions, "relay-2", 1, 10),
    )
    assert len(one) == len(two) == 1
    assert one[0].reference.delivery_id != two[0].reference.delivery_id


@pytest.mark.parametrize("after_xadd", [False, True])
async def test_relay_crash_reclaims_and_rejects_stale_token(rig: Rig, after_xadd: bool) -> None:
    job_id, _ = await rig.ingest()
    (abandoned,) = await claim_publications(rig.sessions, "crashed", 1, 10)
    original = await rig.queue.publish(abandoned.reference) if after_xadd else None
    await rig.expire(Outbox, abandoned.reference.outbox_id)
    (current,) = await claim_publications(rig.sessions, "rescuer", 1, 10)
    assert abandoned.token != current.token
    assert not await finish_publication(rig.sessions, abandoned, original, 1)
    new = await rig.queue.publish(current.reference)
    assert await finish_publication(rig.sessions, current, new, 1)
    for message in await rig.read(2):
        await rig.process(message)
    assert (await rig.job(job_id)).status == "DELIVERED"
    assert len(await rig.attempts(job_id)) == len(rig.receiver.hits) == 1
    assert await rig.queue.pending_count() == 0


async def test_active_duplicate_keeps_pending_until_durable_ack(rig: Rig) -> None:
    job_id, _ = await rig.ingest("gate")
    await rig.relay()
    (original,) = await rig.read()
    await rig.queue.publish(Reference.parse(original.fields))
    (duplicate,) = await rig.read(consumer="other")
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(rig.process(original))
        async with asyncio.timeout(3):
            _, envelope, headers = await rig.receiver.arrivals.get()
        await rig.process(duplicate, "other")
        (started,) = await rig.attempts(job_id)
        assert started.completed_at is None and started.claim_token is not None
        assert headers["x-webhook-attempt-id"] == str(started.id)
        assert headers["x-webhook-delivery-id"] == str(job_id)
        assert (
            envelope["id"] == headers["x-webhook-event-id"] == str((await rig.job(job_id)).event_id)
        )
        assert envelope["data"] == {"demo": True}
        assert headers["content-type"] == "application/json"
        assert await rig.queue.pending_count() == 2
        rig.receiver.release.set()
    await rig.process(duplicate)
    assert await rig.queue.pending_count() == 0
    assert (await rig.job(job_id)).status == "DELIVERED"
    (attempt,) = await rig.attempts(job_id)
    assert (attempt.outcome, attempt.http_status_code) == ("SUCCEEDED", 204)
    assert len(rig.receiver.hits) == 1


@pytest.mark.parametrize("started", [False, True])
async def test_worker_lease_recovery_fences_stale_completion(rig: Rig, started: bool) -> None:
    job_id, _ = await rig.ingest()
    await rig.relay()
    (message,) = await rig.read()
    reference = Reference.parse(message.fields)
    old = await claim_delivery(rig.sessions, reference, "crashed", 10)
    assert isinstance(old, Claim)
    previous = None
    if started:
        previous = await start_attempt(rig.sessions, old, rig.config)
        assert isinstance(previous, Dispatch)
        async with make_http_client(rig.config) as client:
            outcome = await send_http(client, old, previous, rig.config, 0.5)
        assert outcome.outcome == "SUCCEEDED"
        # Simulate dying with a 2xx in hand, before PostgreSQL completion.
    await rig.expire(Delivery, job_id)
    await asyncio.sleep(0.03)
    _, pending = await rig.queue.reclaim("rescuer", 10, "0-0", 1)
    assert pending == [message]
    await rig.process(message, "rescuer")
    if previous:
        assert not await finish_attempt(rig.sessions, old, previous, outcome)
    attempts = await rig.attempts(job_id)
    assert [a.outcome for a in attempts] == (["UNKNOWN", "SUCCEEDED"] if started else ["SUCCEEDED"])
    assert len(rig.receiver.hits) == (2 if started else 1)
    if started:
        assert attempts[0].http_status_code is None
        assert attempts[0].duration_ms is None
        assert attempts[0].claim_token != attempts[1].claim_token
        assert {hit[1]["id"] for hit in rig.receiver.hits} == {
            str((await rig.job(job_id)).event_id)
        }
    assert (await rig.job(job_id)).status == "DELIVERED"
    assert await rig.queue.pending_count() == 0


async def test_crash_after_durable_completion_before_ack_does_not_resend(rig: Rig) -> None:
    job_id, _ = await rig.ingest()
    await rig.relay()
    (message,) = await rig.read()
    claim = await claim_delivery(rig.sessions, Reference.parse(message.fields), "crashed", 10)
    assert isinstance(claim, Claim)
    dispatch = await start_attempt(rig.sessions, claim, rig.config)
    assert isinstance(dispatch, Dispatch)
    async with make_http_client(rig.config) as client:
        result = await send_http(client, claim, dispatch, rig.config, 0.5)
    assert await finish_attempt(rig.sessions, claim, dispatch, result)
    assert await rig.queue.pending_count() == 1
    await rig.process(message, "rescuer")
    assert len(rig.receiver.hits) == 1
    assert (await rig.job(job_id)).status == "DELIVERED"
    assert await rig.queue.pending_count() == 0


async def test_database_completion_error_leaves_pending_message(rig: Rig) -> None:
    job_id, _ = await rig.ingest()
    await rig.relay()
    (message,) = await rig.read()
    async with rig.sessions.begin() as session:
        await session.execute(
            text("""
            CREATE FUNCTION reject_completion() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'injected completion error'; END $$;
        """)
        )
        await session.execute(
            text("""
            CREATE TRIGGER reject_completion BEFORE UPDATE ON delivery_attempts
            FOR EACH ROW EXECUTE FUNCTION reject_completion();
        """)
        )
    with pytest.raises(DBAPIError):
        await rig.process(message)
    assert await rig.queue.pending_count() == 1
    assert (await rig.job(job_id)).status == "PROCESSING"
    (attempt,) = await rig.attempts(job_id)
    assert attempt.completed_at is None
    async with rig.sessions.begin() as session:
        await session.execute(text("DROP TRIGGER reject_completion ON delivery_attempts"))
    await rig.expire(Delivery, job_id)
    await rig.process(message, "rescuer")
    assert [a.outcome for a in await rig.attempts(job_id)] == ["UNKNOWN", "SUCCEEDED"]


@pytest.mark.parametrize("processing", [False, True])
async def test_postgres_repairs_lost_stream_without_amplifying_healthy_work(
    rig: Rig, processing: bool
) -> None:
    job_id, _ = await rig.ingest()
    await rig.relay()
    if processing:
        (message,) = await rig.read()
        claim = await claim_delivery(rig.sessions, Reference.parse(message.fields), "crashed", 10)
        assert isinstance(claim, Claim)
        await rig.expire(Delivery, job_id)
    await asyncio.sleep(0.03)
    assert await recover_notifications(rig.sessions, rig.queue, rig.config) == 0
    await rig.queue.client.delete(rig.queue.stream)
    await rig.queue.initialize()
    await asyncio.sleep(0.03)
    (probe,) = await recovery_candidates(rig.sessions, 2, 0.01, 0.01)
    assert probe.latest and probe.entry_id
    assert not await rig.queue.available(probe.entry_id, probe.latest)
    assert sorted(
        await asyncio.gather(
            schedule_recovery(rig.sessions, probe),
            schedule_recovery(rig.sessions, probe),
        )
    ) == [False, True]
    await rig.relay()
    (message,) = await rig.read()
    assert Reference.parse(message.fields).generation == 1
    await rig.process(message)
    assert (await rig.job(job_id)).status == "DELIVERED"
    assert len(rig.receiver.hits) == 1


@pytest.mark.parametrize(
    ("changes", "reason"),
    [
        ({"is_active": False}, "endpoint_inactive"),
        ({"url": "https://changed.example/webhook"}, "destination_changed"),
        ({}, "destination_not_allowed"),
    ],
)
async def test_destination_changes_and_unapproved_urls_never_send(
    rig: Rig, changes: dict, reason: str
) -> None:
    options = {} if changes else {"url": f"{rig.receiver.base}/unapproved"}
    job_id, endpoint_id = await rig.ingest(**options)
    if changes:
        async with rig.sessions.begin() as session:
            await session.execute(
                update(Endpoint).where(Endpoint.id == endpoint_id).values(**changes)
            )
    await rig.relay()
    (message,) = await rig.read()
    await rig.process(message)
    job = await rig.job(job_id)
    assert (job.status, job.last_error, job.attempt_count) == ("DEAD_LETTER", reason, 0)
    assert await rig.attempts(job_id) == []
    assert rig.receiver.hits == []
    assert await rig.queue.pending_count() == 0


@pytest.mark.parametrize(
    ("mode", "status", "error"),
    [
        ("failure", 503, "http_status"),
        ("redirect", 307, "http_status"),
        ("slow", None, "http_timeout"),
    ],
)
async def test_http_failures_are_terminal_and_redirect_is_not_followed(
    rig: Rig, mode: str, status: int | None, error: str
) -> None:
    job_id, _ = await rig.ingest(
        mode, max_attempts=1, request_timeout_seconds=0.1 if mode == "slow" else 1
    )
    await rig.relay()
    (message,) = await rig.read()
    await rig.process(message)
    (record,) = await rig.attempts(job_id)
    assert (record.outcome, record.http_status_code, record.error_code) == ("FAILED", status, error)
    assert (await rig.job(job_id)).status == "DEAD_LETTER"
    assert [hit[0] for hit in rig.receiver.hits] == [mode]
    assert await rig.queue.pending_count() == 0


async def test_worker_bounds_prefetch_and_drains_on_shutdown(rig: Rig, tmp_path: Path) -> None:
    for _ in range(4):
        await rig.ingest("gate")
    await rig.relay()
    stop = asyncio.Event()
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(
            run_worker(
                rig.sessions, rig.queue, "worker", rig.config, stop, Health(tmp_path / "heartbeat")
            )
        )
        try:
            async with asyncio.timeout(4):
                await rig.receiver.arrivals.get()
                await rig.receiver.arrivals.get()
            assert rig.receiver.peak == 2
            assert len(rig.receiver.hits) == 2
            assert await rig.queue.pending_count() == 2
        finally:
            stop.set()
            rig.receiver.release.set()
    assert len(rig.receiver.hits) == 2
    assert await rig.queue.pending_count() == 0
    assert len(await rig.read(4, "second-worker")) == 2


async def test_unknown_attempt_at_budget_exhaustion_reaches_terminal_state(rig: Rig) -> None:
    job_id, _ = await rig.ingest(max_attempts=1)
    await rig.relay()
    (message,) = await rig.read()
    claim = await claim_delivery(rig.sessions, Reference.parse(message.fields), "crashed", 10)
    assert isinstance(claim, Claim)
    assert isinstance(await start_attempt(rig.sessions, claim, rig.config), Dispatch)
    await rig.expire(Delivery, job_id)
    await rig.process(message, "rescuer")
    job = await rig.job(job_id)
    (attempt,) = await rig.attempts(job_id)
    assert (job.status, job.last_error) == ("DEAD_LETTER", "attempt_budget_exhausted")
    assert (attempt.outcome, attempt.retry_decision) == ("UNKNOWN", "DEAD_LETTER")
    assert rig.receiver.hits == []
    assert await rig.queue.pending_count() == 0


async def test_connection_failure_has_no_http_status(rig: Rig) -> None:
    def disconnect(_reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        writer.transport.abort()

    async with await asyncio.start_server(disconnect, "127.0.0.1", 0) as server:
        url = f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}/webhook"
        rig.config.delivery_demo_urls.add(url)
        job_id, _ = await rig.ingest(url=url, max_attempts=1)
        await rig.relay()
        (message,) = await rig.read()
        await rig.process(message)
    (attempt,) = await rig.attempts(job_id)
    assert (attempt.outcome, attempt.http_status_code, attempt.error_code) == (
        "FAILED",
        None,
        "http_transport",
    )
    assert (await rig.job(job_id)).status == "DEAD_LETTER"
    assert await rig.queue.pending_count() == 0


async def test_slow_receiver_does_not_block_unrelated_delivery(rig: Rig, tmp_path: Path) -> None:
    slow, _ = await rig.ingest("gate")
    fast, _ = await rig.ingest()
    await rig.relay()
    stop = asyncio.Event()
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(
            run_worker(
                rig.sessions,
                rig.queue,
                "worker",
                rig.config,
                stop,
                Health(tmp_path / "health"),
            )
        )
        try:
            async with asyncio.timeout(1.3):
                for _ in range(120):
                    if (await rig.job(fast)).status == "DELIVERED":
                        break
                    await asyncio.sleep(0.01)
            assert (await rig.job(fast)).status == "DELIVERED"
            assert (await rig.job(slow)).status == "PROCESSING"
            async with rig.sessions.begin() as session:
                # Both rows were touched before HTTP. A lingering transaction would lock them.
                for model, pk in [(Delivery, slow), (Endpoint, (await rig.job(slow)).endpoint_id)]:
                    assert await session.get(model, pk, with_for_update={"nowait": True})
        finally:
            stop.set()
            rig.receiver.release.set()
    assert (await rig.job(slow)).status == "DELIVERED"


async def test_approved_delivery_ignores_environment_proxy(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("ALL_PROXY", "http://127.0.0.1:1")
    monkeypatch.setenv("NO_PROXY", "")
    job, _ = await rig.ingest()
    await rig.relay()
    (message,) = await rig.read()
    await rig.process(message)
    assert (await rig.job(job)).status == "DELIVERED"
    assert len(rig.receiver.hits) == 1


async def test_worker_sigkill_after_receiver_commit_recovers_without_duplicate_effect(
    rig: Rig,
    tmp_path: Path,
) -> None:
    from app.delivery.demo_receiver import create_receiver
    from audit_support import background, ledger_counts, loopback

    path = tmp_path / "receiver.sqlite3"
    calls = 0
    app = create_receiver(path, lookup=rig.key_lookup(), lost_response_delay=4)

    @app.middleware("http")
    async def count_requests(request, call_next):
        nonlocal calls
        if request.method == "POST":
            calls += 1
        return await call_next(request)

    async with loopback(app) as base:
        target = f"{base}/lost-response"
        job, _ = await rig.ingest(url=target)
        urls = {target}
        async with background("worker", rig.config, rig.queue, urls, tmp_path / "first") as worker:
            await rig.relay()
            for _ in range(300):
                if ledger_counts(path) == (1, 1, 0):
                    break
                await asyncio.sleep(0.005)
            assert ledger_counts(path) == (1, 1, 0)
            assert (await rig.job(job)).status == "PROCESSING"
            (attempt,) = await rig.attempts(job)
            assert attempt.completed_at is None
            worker.kill()
            assert await worker.wait() == -9
        async with background("worker", rig.config, rig.queue, urls, tmp_path / "second"):
            for _ in range(600):
                if (await rig.job(job)).status == "DELIVERED":
                    break
                await asyncio.sleep(0.01)
            assert (await rig.job(job)).status == "DELIVERED"
        assert calls == 2
        assert ledger_counts(path) == (1, 1, 0)
        assert [attempt.outcome for attempt in await rig.attempts(job)] == ["UNKNOWN", "SUCCEEDED"]
        assert await rig.queue.pending_count() == 0


async def test_receiver_effect_failure_rolls_back_dedup_key(tmp_path: Path) -> None:
    import sqlite3
    from contextlib import closing

    from app.delivery.demo_receiver import initialize, record_effect
    from audit_support import ledger_counts

    path = tmp_path / "receiver.sqlite3"
    event = uuid4()
    initialize(path)
    with closing(sqlite3.connect(path)) as db:
        db.execute("""
            CREATE TRIGGER fail_effect BEFORE INSERT ON business_effects
            BEGIN SELECT RAISE(ABORT, 'effect failed'); END;
        """)
        with pytest.raises(sqlite3.IntegrityError):
            await asyncio.to_thread(record_effect, path, event)
        assert ledger_counts(path) == (0, 0, 0)
        db.execute("DROP TRIGGER fail_effect")
    assert await asyncio.to_thread(record_effect, path, event)
    assert not await asyncio.to_thread(record_effect, path, event)
    assert ledger_counts(path) == (1, 1, 0)


async def test_relay_releases_database_lock_before_xadd(
    rig: Rig, monkeypatch: pytest.MonkeyPatch
) -> None:
    await rig.ingest()
    entered = asyncio.Event()
    release = asyncio.Event()
    publish = rig.queue.publish

    async def delayed_publish(reference: Reference) -> str:
        entered.set()
        await release.wait()
        return await publish(reference)

    monkeypatch.setattr(rig.queue, "publish", delayed_publish)
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(rig.relay())
        try:
            await asyncio.wait_for(entered.wait(), 3)
            async with rig.sessions.begin() as session:
                row = await session.scalar(select(Outbox).with_for_update(nowait=True))
                assert row.publication_status == "PROCESSING"
        finally:
            release.set()
    async with rig.sessions() as session:
        assert await session.scalar(select(Outbox.publication_status)) == "PUBLISHED"
