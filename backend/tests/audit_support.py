import asyncio
import json
import os
import socket
import sqlite3
import sys
from contextlib import asynccontextmanager, closing, nullcontext
from pathlib import Path

import uvicorn


@asynccontextmanager
async def loopback(app):
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen()
        port = listener.getsockname()[1]
        server = uvicorn.Server(uvicorn.Config(app, access_log=False, log_level="error"))
        server.capture_signals = nullcontext
        task = asyncio.create_task(server.serve(sockets=[listener]))
        try:
            for _ in range(500):
                if server.started:
                    break
                if task.done():
                    await task
                    raise RuntimeError("Loopback receiver failed to start")
                await asyncio.sleep(0.01)
            assert server.started
            yield f"http://127.0.0.1:{port}"
        finally:
            server.should_exit = True
            await task


def ledger_counts(path: Path) -> tuple[int, int, int]:
    with closing(sqlite3.connect(path)) as db:
        return db.execute("""
            SELECT (SELECT count(*) FROM processed_events),
                   count(*), count(*) - count(DISTINCT event_id)
            FROM business_effects
        """).fetchone()


@asynccontextmanager
async def background(role, settings, queue, urls, health: Path, concurrency: int = 1):
    env = {
        **os.environ,
        "DATABASE_URL": str(settings.database_url),
        "REDIS_URL": str(settings.redis_url),
        "ENVIRONMENT": "test",
        "SIGNING_MASTER_KEY": settings.signing_master_key.get_secret_value(),
        "DELIVERY_DEMO_MODE": "true",
        "DELIVERY_DEMO_URLS": json.dumps(sorted(urls)),
        "DELIVERY_STREAM": queue.stream,
        "DELIVERY_GROUP": queue.group,
        "DELIVERY_CONCURRENCY": str(concurrency),
        "DELIVERY_POLL_INTERVAL": "0.02",
        "DELIVERY_READ_MS": "20",
        "DELIVERY_PROCESSING_LEASE": "3",
        "DELIVERY_LEASE_MARGIN": "0.5",
        "DELIVERY_HTTP_DEADLINE": "2",
        "DELIVERY_PENDING_IDLE_MS": "3000",
        "DELIVERY_PENDING_INTERVAL": "0.05",
    }
    health.unlink(missing_ok=True)
    with health.with_suffix(".log").open("wb") as log:
        proc = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "app.delivery",
            role,
            "--health-file",
            str(health),
            env=env,
            stdout=log,
            stderr=log,
        )
        try:
            for _ in range(500):
                if health.exists() and json.loads(health.read_text())["state"] == "ready":
                    break
                assert proc.returncode is None, health.with_suffix(".log").read_text()
                await asyncio.sleep(0.01)
            else:
                raise AssertionError(health.with_suffix(".log").read_text())
            yield proc
        finally:
            if proc.returncode is None:
                proc.terminate()
                try:
                    await asyncio.wait_for(proc.wait(), 6)
                except TimeoutError:
                    proc.kill()
                    await proc.wait()
                    raise
