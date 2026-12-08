import argparse
import asyncio
import logging
import signal
from pathlib import Path
from uuid import uuid4

from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.delivery.config import DeliverySettings
from app.delivery.health import Health
from app.delivery.runtime import run_relay, run_worker
from app.delivery.streams import RedisStreams

logger = logging.getLogger(__name__)


async def run(role: str, health: Health, config: DeliverySettings) -> None:
    identity = f"{config.delivery_identity_prefix}-{role}-{uuid4().hex}"
    engine = create_async_engine(
        str(config.database_url),
        pool_pre_ping=True,
        pool_timeout=config.health_timeout_seconds,
        hide_parameters=True,
        connect_args={
            "timeout": config.health_timeout_seconds,
            "command_timeout": config.health_timeout_seconds,
        },
    )
    redis = Redis.from_url(
        str(config.redis_url),
        decode_responses=False,
        socket_connect_timeout=config.health_timeout_seconds,
        socket_timeout=config.health_timeout_seconds + config.delivery_read_ms / 1000,
        retry=Retry(NoBackoff(), 0),
    )
    queue = RedisStreams(redis, config.delivery_stream, config.delivery_group)
    sessions = async_sessionmaker(engine, expire_on_commit=False)
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    health.report("starting")
    logger.info("process_started role=%s identity=%s", role, identity)
    try:
        target = run_relay if role == "relay" else run_worker
        await target(sessions, queue, identity, config, stop, health)
    finally:
        health.report("stopped")
        try:
            await queue.close()
        finally:
            await engine.dispose()
        logger.info("process_stopped role=%s identity=%s", role, identity)


def main() -> None:
    parser = argparse.ArgumentParser(description="Run a webhook outbox relay or delivery worker")
    parser.add_argument("role", choices=("relay", "worker"))
    parser.add_argument("--health-file", type=Path)
    args = parser.parse_args()
    config = DeliverySettings()  # type: ignore[call-arg]
    if args.role == "worker" and not config.delivery_demo_mode:
        parser.error("Worker requires explicit demo mode and allowlisted demo URLs")
    health = Health(args.health_file or Path(f"/tmp/webhook-{args.role}.health"))
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    logging.getLogger("httpx").setLevel(logging.WARNING)
    asyncio.run(run(args.role, health, config))


if __name__ == "__main__":
    main()
