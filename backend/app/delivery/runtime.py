import asyncio
import logging

import asyncpg
import httpx
from redis.exceptions import RedisError
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.delivery.config import DeliverySettings
from app.delivery.dispatch import process_message
from app.delivery.health import Health
from app.delivery.outbound import DemoTransport
from app.delivery.relay import recover_notifications, relay_once
from app.delivery.scheduler import schedule_due
from app.delivery.streams import Message, Queue, RedisStreams

logger = logging.getLogger(__name__)
ERRORS = (RedisError, SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError)
SessionFactory = async_sessionmaker[AsyncSession]


async def pause(stop: asyncio.Event, seconds: float) -> None:
    try:
        async with asyncio.timeout(seconds):
            await stop.wait()
    except TimeoutError:
        pass


def make_http_client(config: DeliverySettings) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        trust_env=False,
        follow_redirects=False,
        transport=DemoTransport(
            config,
            httpx.Limits(
                max_connections=config.delivery_concurrency,
                max_keepalive_connections=config.delivery_concurrency,
            ),
        ),
    )


async def run_relay(
    sessions: SessionFactory,
    queue: Queue,
    identity: str,
    config: DeliverySettings,
    stop: asyncio.Event,
    health: Health,
) -> None:
    loop = asyncio.get_running_loop()
    recover_at = 0.0
    while not stop.is_set():
        try:
            await schedule_due(sessions, config.delivery_recovery_batch_size)
            publication_ok = await relay_once(sessions, queue, identity, config)
            if publication_ok:
                if loop.time() >= recover_at:
                    recover_at = loop.time() + config.delivery_recovery_interval
                    await recover_notifications(sessions, queue, config)
                await queue.ping()
            health.report("ready" if publication_ok else "dependency_unavailable")
        except ERRORS as exc:
            health.report("dependency_unavailable")
            logger.warning("relay_iteration_failed error=%s", type(exc).__name__)
        await pause(stop, config.delivery_poll_interval)


async def run_worker(
    sessions: SessionFactory,
    queue: RedisStreams,
    identity: str,
    config: DeliverySettings,
    stop: asyncio.Event,
    health: Health,
) -> None:
    loop = asyncio.get_running_loop()
    recover_at = 0.0
    probe_at = 0.0
    cursor = "0-0"
    initialized = False
    active: set[asyncio.Task[None]] = set()

    async with make_http_client(config) as client, asyncio.TaskGroup() as tasks:

        async def process(message: Message) -> None:
            try:
                await process_message(sessions, queue, client, identity, config, message)
            except ERRORS as exc:
                health.report("dependency_unavailable")
                logger.warning(
                    "dispatch_incomplete entry_id=%s error=%s", message.entry_id, type(exc).__name__
                )

        while not stop.is_set():
            if len(active) >= config.delivery_concurrency:
                await asyncio.wait(active, return_when=asyncio.FIRST_COMPLETED)
                continue
            capacity = min(config.delivery_batch_size, config.delivery_concurrency - len(active))
            try:
                if not initialized:
                    await queue.initialize()
                    initialized = True
                    cursor = "0-0"
                if loop.time() >= probe_at:
                    async with sessions() as session:
                        await session.scalar(select(1))
                    probe_at = loop.time() + config.health_timeout_seconds
                messages = []
                if loop.time() >= recover_at:
                    if await queue.pending_count():
                        cursor, messages = await queue.reclaim(
                            identity,
                            config.delivery_pending_idle_ms,
                            cursor,
                            min(capacity, config.delivery_recovery_batch_size),
                        )
                    else:
                        cursor = "0-0"
                    recover_at = loop.time() + config.delivery_pending_interval
                if not messages:
                    messages = await queue.read(identity, capacity, config.delivery_read_ms)
                health.report("ready")
            except ERRORS as exc:
                initialized = False
                health.report("dependency_unavailable")
                logger.warning("worker_poll_failed error=%s", type(exc).__name__)
                await pause(stop, config.delivery_poll_interval)
                continue

            if stop.is_set():
                break  # Any just-read entries remain in the PEL for recovery.
            for message in messages:
                task = tasks.create_task(process(message))
                active.add(task)
                task.add_done_callback(active.discard)
