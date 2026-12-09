"""Opt-in benchmark. Run with pytest -s tests/benchmark_delivery.py."""

import asyncio
import json
from collections import Counter
from contextlib import AsyncExitStack
from pathlib import Path

import pytest
from app.delivery.demo_receiver import create_receiver
from app.delivery.health import Health
from app.delivery.runtime import run_relay
from app.models import Delivery
from audit_support import background, ledger_counts, loopback
from sqlalchemy import func, select
from test_delivery_live import Rig, receiver, rig  # noqa: F401

EVENTS = 60
RECEIVER_LATENCY = 0.05


@pytest.mark.integration
@pytest.mark.asyncio
@pytest.mark.parametrize(("workers", "concurrency"), [(1, 1), (1, 5), (3, 5)])
async def test_benchmark(rig: Rig, tmp_path: Path, workers: int, concurrency: int) -> None:  # noqa: F811
    path = tmp_path / "benchmark.sqlite3"
    app = create_receiver(path, lookup=rig.key_lookup(), latency=RECEIVER_LATENCY)
    requests = Counter()
    active = peak = 0

    @app.middleware("http")
    async def measure(request, call_next):
        nonlocal active, peak
        requests[request.headers["x-webhook-event-id"]] += 1
        active += 1
        peak = max(peak, active)
        try:
            return await call_next(request)
        finally:
            active -= 1

    async with loopback(app) as base, AsyncExitStack() as processes:
        url = f"{base}/webhook"
        for _ in range(EVENTS):
            await rig.ingest(url=url)
        for index in range(workers):
            await processes.enter_async_context(
                background(
                    "worker",
                    rig.config,
                    rig.queue,
                    {url},
                    tmp_path / f"worker-{index}",
                    concurrency,
                )
            )
        loop = asyncio.get_running_loop()
        stop = asyncio.Event()
        config = rig.config.model_copy(update={"delivery_notification_grace": 60})
        async with asyncio.TaskGroup() as tasks:
            started = loop.time()
            tasks.create_task(
                run_relay(
                    rig.sessions,
                    rig.queue,
                    "benchmark-relay",
                    config,
                    stop,
                    Health(tmp_path / "relay"),
                )
            )
            try:
                async with asyncio.timeout(30):
                    for _ in range(3000):
                        async with rig.sessions() as session:
                            statuses = dict(
                                (
                                    await session.execute(
                                        select(Delivery.status, func.count()).group_by(
                                            Delivery.status
                                        )
                                    )
                                ).all()
                            )
                        completed = statuses.get("DELIVERED", 0)
                        failures = statuses.get("DEAD_LETTER", 0)
                        if completed + failures == EVENTS:
                            break
                        await asyncio.sleep(0.01)
                    else:
                        pytest.fail("Benchmark did not reach terminal states")
                elapsed = loop.time() - started
            finally:
                stop.set()
        processed, effects, duplicates = ledger_counts(path)
        print(
            json.dumps(
                {
                    "workers": workers,
                    "concurrency_per_worker": concurrency,
                    "receiver_latency_ms": RECEIVER_LATENCY * 1000,
                    "events": EVENTS,
                    "completed": completed,
                    "seconds": round(elapsed, 3),
                    "throughput": round(completed / elapsed, 2),
                    "max_in_flight": peak,
                    "duplicate_http_requests": sum(requests.values()) - len(requests),
                    "business_effects": effects,
                    "duplicate_business_effects": duplicates,
                    "failures": failures,
                }
            )
        )
        assert completed == processed == effects == EVENTS
        assert duplicates == 0
        assert 1 <= peak <= workers * concurrency
