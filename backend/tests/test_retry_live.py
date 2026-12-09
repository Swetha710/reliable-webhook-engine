import asyncio
from datetime import timedelta

import pytest
from app.delivery.demo_receiver import create_receiver
from app.delivery.relay import relay_once
from app.delivery.scheduler import schedule_due
from app.delivery.streams import RedisStreams, Reference
from app.models import Delivery, Outbox
from audit_support import ledger_counts, loopback
from redis.asyncio import Redis
from sqlalchemy import func, select, text, update
from sqlalchemy.exc import DBAPIError
from test_delivery_live import Rig, receiver  # noqa: F401
from test_delivery_live import rig as fixture_rig

rig = fixture_rig
pytestmark = [pytest.mark.integration, pytest.mark.asyncio]


async def deliver(rig: Rig) -> None:
    await rig.relay()
    (message,) = await rig.read()
    await rig.process(message)


async def force_due(rig: Rig, job) -> None:
    async with rig.sessions.begin() as session:
        await session.execute(
            update(Delivery)
            .where(Delivery.id == job)
            .values(next_attempt_at=func.now() - timedelta(seconds=1))
        )


@pytest.mark.parametrize(
    ("mode", "expected", "statuses"),
    [
        ("transient", "DELIVERED", [503, 503, 200]),
        ("permanent", "DEAD_LETTER", [400]),
        ("exhaust", "DEAD_LETTER", [503, 503, 503]),
        ("timeout", "DELIVERED", [None, 200]),
    ],
)
async def test_delivery_sequences(rig: Rig, tmp_path, mode, expected, statuses):
    path = tmp_path / "demo.sqlite3"
    async with loopback(
        create_receiver(path, lookup=rig.key_lookup(), lost_response_delay=0.3)
    ) as base:
        url = f"{base}/sequence/{mode}"
        rig.config.delivery_demo_urls.add(url)
        job, _ = await rig.ingest(
            url=url, max_attempts=3, request_timeout_seconds=0.15, initial_retry_delay_seconds=1
        )
        for index in range(len(statuses)):
            await deliver(rig)
            if index + 1 < len(statuses):
                assert (await rig.job(job)).status == "RETRY_SCHEDULED"
                await force_due(rig, job)
                assert await schedule_due(rig.sessions, 4) == 1
        assert (await rig.job(job)).status == expected
        attempts = await rig.attempts(job)
        assert [attempt.http_status_code for attempt in attempts] == statuses
        assert [a.retry_decision for a in attempts[:-1]] == ["RETRY_SCHEDULED"] * (
            len(statuses) - 1
        )
        assert ledger_counts(path)[1:] == (int(expected == "DELIVERED"), 0)
        assert await schedule_due(rig.sessions, 4) == 0


async def test_retry_after_stale_notification_scheduler_race_and_redis_outage(
    rig: Rig,
    tmp_path,
):
    async with loopback(
        create_receiver(tmp_path / "demo.sqlite3", lookup=rig.key_lookup())
    ) as base:
        url = f"{base}/sequence/limited"
        rig.config.delivery_demo_urls.add(url)
        job, _ = await rig.ingest(url=url, initial_retry_delay_seconds=1)
        await rig.relay()
        (first,) = await rig.read()
        await rig.process(first)
        (attempt,) = await rig.attempts(job)
        assert attempt.retry_at - attempt.completed_at == timedelta(seconds=1)
        await rig.queue.publish(Reference.parse(first.fields))
        (duplicate,) = await rig.read()
        await rig.process(duplicate)
        assert await schedule_due(rig.sessions, 4) == 0
        assert (await rig.job(job)).attempt_count == 1
        async with rig.sessions.begin() as session:
            await session.execute(
                text("""
                CREATE FUNCTION reject_retry() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'injected scheduling failure'; END $$;
            """)
            )
            await session.execute(
                text("""
                CREATE TRIGGER reject_retry BEFORE INSERT ON outbox
                FOR EACH ROW EXECUTE FUNCTION reject_retry()
            """)
            )
        await asyncio.sleep(1)
        with pytest.raises(DBAPIError):
            await schedule_due(rig.sessions, 4)
        assert (await rig.job(job)).status == "RETRY_SCHEDULED"
        async with rig.sessions.begin() as session:
            assert await session.scalar(select(func.count()).select_from(Outbox)) == 1
            await session.execute(text("DROP TRIGGER reject_retry ON outbox"))
        # New scheduler transactions race on the same committed due row.
        result = await asyncio.gather(schedule_due(rig.sessions, 4), schedule_due(rig.sessions, 4))
        assert sorted(result) == [0, 1]
        offline = RedisStreams(
            Redis.from_url("redis://127.0.0.1:1/0", socket_connect_timeout=0.1),
            rig.queue.stream,
            rig.queue.group,
        )
        try:
            assert not await relay_once(rig.sessions, offline, "offline", rig.config)
        finally:
            await offline.close()
        assert (await rig.job(job)).status == "PENDING"
        await rig.queue.publish(Reference.parse(first.fields))
        (stale,) = await rig.read()
        await rig.process(stale)
        assert (await rig.job(job)).attempt_count == 1
        await asyncio.sleep(0.05)
        await deliver(rig)
        assert (await rig.job(job)).status == "DELIVERED"
        assert (await rig.attempts(job))[1].started_at >= attempt.retry_at


async def test_replay_audit_isolation_idempotency_and_concurrent_conflict(rig: Rig, tmp_path):
    from app.main import create_app
    from httpx import ASGITransport, AsyncClient
    from pydantic import SecretStr
    from test_ingestion_api import Harness

    path = tmp_path / "demo.sqlite3"
    async with loopback(create_receiver(path, lookup=rig.key_lookup())) as base:
        target = f"{base}/sequence/repair"
        cfg = rig.config.model_copy(
            update={
                "development_endpoint_hosts": {"127.0.0.1"},
                "admin_api_key": SecretStr("test-admin-credential-with-32-characters"),
            }
        )
        cfg.delivery_demo_urls.add(target)
        app = create_app(cfg)
        async with (
            app.router.lifespan_context(app),
            AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client,
        ):
            api = Harness(app, client)
            _, headers, issued = await api.producer()
            _, outsider, _ = await api.producer("other")
            endpoint = await api.endpoint(
                headers, url=target, max_attempts=2, rate_limit_per_second=10000
            )
            await api.subscribe(headers, endpoint)
            keys_url = f"/endpoints/{endpoint['id']}/signing-keys"
            issued_key = await api.call("POST", keys_url, headers=headers)
            assert issued_key.status_code == 201
            assert (
                await api.call(
                    "POST", f"{keys_url}/{issued_key.json()['id']}/activate", headers=headers
                )
            ).status_code == 200
            receipt = (await api.publish(headers)).json()
            event_id = receipt["event_id"]
            jobs = await api.call("GET", f"/events/{event_id}/deliveries", headers=headers)
            job = jobs.json()["items"][0]["id"]
            await deliver(rig)
            listing = await api.call(
                "GET",
                "/deliveries/dead-letter?event_type=payment.succeeded"
                "&failure_reason=http_status&replay_eligible=true",
                headers=headers,
            )
            assert [item["id"] for item in listing.json()["items"]] == [job]
            route = f"/deliveries/{job}/replay"
            endpoint_route = f"/endpoints/{endpoint['id']}"
            assert (
                await api.call("POST", route, headers={**outsider, "Idempotency-Key": "foreign"})
            ).status_code == 404
            for change in ({"is_active": False}, {"is_active": True, "url": f"{base}/webhook"}):
                assert (
                    await api.call("PATCH", endpoint_route, json=change, headers=headers)
                ).status_code == 200
                assert (
                    await api.call(
                        "POST",
                        route,
                        headers={
                            **headers,
                            "Idempotency-Key": "blocked",
                        },
                    )
                ).status_code == 409
            assert (
                await api.call("PATCH", endpoint_route, json={"url": target}, headers=headers)
            ).status_code == 200
            keys = ["key-one", "key-two"]

            async def replay(key):
                return await api.call("POST", route, headers={**headers, "Idempotency-Key": key})

            results = await asyncio.gather(*(replay(key) for key in keys))
            assert sorted(x.status_code for x in results) == [202, 409]
            winner = next(i for i, result in enumerate(results) if result.status_code == 202)
            audit = results[winner].json()
            assert audit["requested_by"] == issued["id"]
            assert audit["previous_attempt_count"] == audit["replay_generation"] == 1
            assert audit["previous_failure_reason"] == "http_status"
            await deliver(rig)
            assert (await replay(keys[winner])).json() == audit
            assert (await replay("different")).status_code == 409
            history = await api.call("GET", f"/deliveries/{job}/replays", headers=headers)
            assert history.json()["items"] == [audit]
            attempts = await api.call("GET", f"/deliveries/{job}/attempts", headers=headers)
            assert [
                (a["attempt_number"], a["replay_generation"], a["http_status_code"])
                for a in attempts.json()["items"]
            ] == [(1, 0, 400), (2, 1, 200)]
            final = await api.call("GET", f"/deliveries/{job}", headers=headers)
            assert final.json()["event_id"] == event_id
            assert final.json()["status"] == "DELIVERED"
            assert ledger_counts(path) == (1, 1, 0)


async def test_retry_after_beyond_horizon_is_terminal_and_ineligible(rig: Rig):
    from app.delivery.dispatch import (
        Claim,
        Dispatch,
        Outcome,
        claim_delivery,
        finish_attempt,
        start_attempt,
    )

    job, _ = await rig.ingest()
    await rig.relay()
    (message,) = await rig.read()
    claim = await claim_delivery(rig.sessions, Reference.parse(message.fields), "test", 5)
    assert isinstance(claim, Claim)
    attempt = await start_attempt(rig.sessions, claim, rig.config)
    assert isinstance(attempt, Dispatch)
    assert await finish_attempt(
        rig.sessions,
        claim,
        attempt,
        Outcome("FAILED", 1, 503, "http_status", retryable=True, retry_after_header="86401"),
    )
    final = await rig.job(job)
    assert final.status == "DEAD_LETTER"
    assert final.last_error == "retry_after_horizon"
    assert final.next_attempt_at is None
    assert not final.replay_eligible
    assert await schedule_due(rig.sessions, 4) == 0


async def test_endpoint_edits_do_not_change_existing_retry_budget(rig: Rig):
    from app.models import Endpoint

    job, endpoint = await rig.ingest("failure", max_attempts=2)
    async with rig.sessions.begin() as session:
        await session.execute(
            update(Endpoint)
            .where(Endpoint.id == endpoint)
            .values(
                max_attempts=1,
                initial_retry_delay_seconds=123,
                max_retry_delay_seconds=123,
            )
        )
    await deliver(rig)
    first = await rig.job(job)
    assert (first.status, first.retry_budget, first.retry_initial) == ("RETRY_SCHEDULED", 2, 2)
    await force_due(rig, job)
    assert await schedule_due(rig.sessions, 4) == 1
    await deliver(rig)
    exhausted = await rig.job(job)
    assert (exhausted.status, exhausted.attempt_count) == ("DEAD_LETTER", 2)
