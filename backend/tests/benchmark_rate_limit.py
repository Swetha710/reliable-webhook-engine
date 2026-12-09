"""Opt-in real-worker shared endpoint benchmark."""

import asyncio
import json
from contextlib import AsyncExitStack

import pytest
from app.delivery.demo_receiver import create_receiver
from app.delivery.health import Health
from app.delivery.runtime import run_relay
from app.models import Delivery
from audit_support import background, ledger_counts, loopback
from sqlalchemy import func, select
from test_delivery_live import Rig, receiver  # noqa: F401
from test_delivery_live import rig as fixture_rig
from test_security_live import add_event

rig = fixture_rig
EVENTS = 60
LATENCY = 0.05


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("workers", "rate", "burst"), [(1, 10000, 100), (3, 10000, 100), (3, 20, 3)]
)
async def test_shared_endpoint_benchmark(rig: Rig, tmp_path, workers, rate, burst):
    path = tmp_path / "benchmark.sqlite3"
    app = create_receiver(path, lookup=rig.key_lookup(), latency=LATENCY)
    arrivals = []

    @app.middleware("http")
    async def observe(_request, call_next):
        arrivals.append(asyncio.get_running_loop().time())
        return await call_next(_request)

    async with loopback(app) as base, AsyncExitStack() as children:
        url = f"{base}/webhook"
        first, _ = await rig.ingest(url=url, rate_limit_per_second=rate, burst_capacity=burst)
        for _ in range(EVENTS - 1):
            await add_event(rig, first)
        for index in range(workers):
            await children.enter_async_context(
                background(
                    "worker",
                    rig.config,
                    rig.queue,
                    {url},
                    tmp_path / f"worker-{index}",
                    5,
                )
            )
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        async with asyncio.TaskGroup() as tasks:
            started = loop.time()
            tasks.create_task(
                run_relay(
                    rig.sessions,
                    rig.queue,
                    "bench",
                    rig.config,
                    stop,
                    Health(tmp_path / "relay"),
                )
            )
            try:
                async with asyncio.timeout(30):
                    for _ in range(3000):
                        async with rig.sessions() as session:
                            row = (
                                await session.execute(
                                    select(
                                        func.count().filter(Delivery.status == "DELIVERED"),
                                        func.count().filter(Delivery.status == "DEAD_LETTER"),
                                        func.sum(Delivery.attempt_count),
                                        func.sum(Delivery.rate_limit_deferrals),
                                    )
                                )
                            ).one()
                        completed, dead, attempts, deferrals = row
                        if completed + dead == EVENTS:
                            break
                        await asyncio.sleep(0.01)
                    else:
                        pytest.fail("Benchmark did not complete")
                elapsed = loop.time() - started
            finally:
                stop.set()
        _, effects, duplicates = ledger_counts(path)
        peak = max(sum(0 <= later - at < 0.1 for later in arrivals) for at in arrivals)
        print(
            json.dumps(
                {
                    "events": EVENTS,
                    "completed": completed,
                    "workers": workers,
                    "concurrency": 5,
                    "rate": rate,
                    "burst": burst,
                    "seconds": round(elapsed, 3),
                    "throughput": round(completed / elapsed, 2),
                    "peak_arrivals_100ms": peak,
                    "deferrals": deferrals,
                    "http_attempts": attempts,
                    "duplicate_effects": duplicates,
                    "failures": dead,
                }
            )
        )
        assert completed == attempts == effects == len(arrivals) == EVENTS
        assert duplicates == dead == 0
        if rate == 20:
            assert deferrals > 0
            # Allow read/publish/polling uncertainty in receiver timings. The limiter
            # uses Redis grant time and the receiver observes subsequent HTTP arrivals.
            assert elapsed >= (EVENTS - burst) / rate - 0.1
            assert peak <= burst + 20 * 0.1 + 2
