import asyncio
import logging
from dataclasses import dataclass
from datetime import timedelta
from enum import Enum
from uuid import UUID, uuid4

import httpx
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.delivery.config import DeliverySettings, valid_demo_url
from app.delivery.streams import Message, Queue, Reference
from app.models import Attempt, Delivery, DeliveryStatus, Endpoint, Event, Outbox

logger = logging.getLogger(__name__)
SessionFactory = async_sessionmaker[AsyncSession]


class Disposition(Enum):
    ACK = "ack"
    WAIT = "wait"


@dataclass(frozen=True, slots=True)
class Claim:
    delivery_id: UUID
    token: UUID


@dataclass(frozen=True, slots=True)
class Dispatch:
    attempt_id: UUID
    event_id: UUID
    url: str
    envelope: dict
    endpoint_timeout: float


@dataclass(frozen=True, slots=True)
class Outcome:
    outcome: str
    duration_ms: int | None
    status_code: int | None = None
    error_code: str | None = None
    message: str | None = None


def terminal(job: Delivery, error: str | None) -> None:
    job.status = DeliveryStatus.DEAD_LETTER if error else DeliveryStatus.DELIVERED
    job.last_error = error
    job.next_attempt_at = None
    job.claimed_by = None
    job.claimed_at = None
    job.lease_expires_at = None
    job.claim_token = None


async def claim_delivery(
    sessions: SessionFactory, reference: Reference, worker_id: str, lease_seconds: float
) -> Claim | Disposition:
    async with sessions.begin() as session:
        publication = await session.get(Outbox, reference.outbox_id)
        if (
            publication is None
            or publication.delivery_id != reference.delivery_id
            or publication.generation != reference.generation
            or publication.message_type != "delivery.requested"
        ):
            logger.warning("unrecognized_notification delivery_id=%s", reference.delivery_id)
            return Disposition.ACK
        job = await session.get(Delivery, reference.delivery_id, with_for_update=True)
        if job is None or job.status in {DeliveryStatus.DELIVERED, DeliveryStatus.DEAD_LETTER}:
            return Disposition.ACK
        now = await session.scalar(select(func.clock_timestamp()))
        if job.status == DeliveryStatus.PROCESSING and (
            job.lease_expires_at is None or job.lease_expires_at <= now
        ):
            previous = await session.scalar(
                select(Attempt).where(
                    Attempt.delivery_id == job.id,
                    Attempt.attempt_number == job.attempt_count,
                    Attempt.claim_token == job.claim_token,
                    Attempt.completed_at.is_(None),
                )
            )
            if previous is not None:
                previous.completed_at = now
                previous.outcome = "UNKNOWN"
                previous.error_code = "lease_expired"
                previous.sanitized_error_message = "Worker ownership expired before completion"
                maximum = await session.scalar(
                    select(Endpoint.max_attempts).where(Endpoint.id == job.endpoint_id)
                )
                if job.attempt_count >= maximum:
                    previous.retry_decision = "DEAD_LETTER"
                    terminal(job, "attempt_budget_exhausted")
                    return Disposition.ACK
                previous.retry_decision = "RECLAIM"
        elif not (
            job.status == DeliveryStatus.PENDING
            and job.next_attempt_at is not None
            and job.next_attempt_at <= now
        ):
            return Disposition.WAIT

        token = uuid4()
        job.status = DeliveryStatus.PROCESSING
        job.claimed_by = worker_id
        job.claimed_at = now
        job.lease_expires_at = now + timedelta(seconds=lease_seconds)
        job.claim_token = token
        return Claim(job.id, token)


def rejection(job: Delivery, endpoint: Endpoint, config: DeliverySettings) -> str | None:
    if not endpoint.is_active:
        return "endpoint_inactive"
    if job.destination_url is None:
        return "destination_snapshot_missing"
    if job.destination_url != endpoint.url:
        return "destination_changed"
    if (
        not config.delivery_demo_mode
        or config.environment not in {"development", "test"}
        or job.destination_url not in config.delivery_demo_urls
        or not valid_demo_url(job.destination_url)
    ):
        return "destination_not_allowed"
    if job.attempt_count >= endpoint.max_attempts:
        return "attempt_budget_exhausted"
    return None


async def start_attempt(
    sessions: SessionFactory, claim: Claim, config: DeliverySettings
) -> Dispatch | Disposition:
    async with sessions.begin() as session:
        job = await session.get(Delivery, claim.delivery_id, with_for_update=True)
        if job is None or job.status != DeliveryStatus.PROCESSING or job.claim_token != claim.token:
            return Disposition.WAIT
        # Order dispatch against endpoint patches without holding locks across HTTP.
        endpoint = await session.get(Endpoint, job.endpoint_id, with_for_update={"read": True})
        now = await session.scalar(select(func.clock_timestamp()))
        if job.lease_expires_at is None or job.lease_expires_at <= now:
            return Disposition.WAIT
        error = rejection(job, endpoint, config)
        if error:
            terminal(job, error)
            return Disposition.ACK

        started = await session.scalar(
            select(Attempt.id).where(
                Attempt.delivery_id == job.id,
                Attempt.attempt_number == job.attempt_count,
                Attempt.claim_token == claim.token,
            )
        )
        if started is not None:
            return Disposition.WAIT
        event = await session.get(Event, job.event_id)
        job.lease_expires_at = now + timedelta(seconds=config.delivery_processing_lease)
        job.attempt_count += 1
        attempt = Attempt(
            id=uuid4(),
            delivery_id=job.id,
            attempt_number=job.attempt_count,
            claim_token=claim.token,
            started_at=now,
        )
        session.add(attempt)
        return Dispatch(
            attempt.id,
            event.id,
            job.destination_url,
            {
                "id": str(event.id),
                "type": event.event_type,
                "created_at": event.created_at.isoformat(),
                "data": event.payload,
            },
            endpoint.request_timeout_seconds,
        )


async def finish_attempt(
    sessions: SessionFactory, claim: Claim, dispatch: Dispatch, result: Outcome
) -> bool:
    async with sessions.begin() as session:
        job = await session.get(Delivery, claim.delivery_id, with_for_update=True)
        now = await session.scalar(select(func.clock_timestamp()))
        if (
            job is None
            or job.status != DeliveryStatus.PROCESSING
            or job.claim_token != claim.token
            or job.lease_expires_at is None
            or job.lease_expires_at <= now
        ):
            return False
        attempt = await session.get(Attempt, dispatch.attempt_id)
        if (
            attempt is None
            or attempt.delivery_id != claim.delivery_id
            or attempt.claim_token != claim.token
            or attempt.completed_at is not None
        ):
            return False
        attempt.completed_at = now
        attempt.http_status_code = result.status_code
        attempt.duration_ms = result.duration_ms
        attempt.outcome = result.outcome
        attempt.error_code = result.error_code
        attempt.sanitized_error_message = result.message
        attempt.retry_decision = "NONE" if result.outcome == "SUCCEEDED" else "DEAD_LETTER"
        terminal(job, result.error_code)
        if result.outcome == "SUCCEEDED":
            job.delivered_at = now
    return True


async def send_http(
    client: httpx.AsyncClient,
    claim: Claim,
    dispatch: Dispatch,
    config: DeliverySettings,
    seconds: float,
) -> Outcome:
    if seconds <= 0:
        return Outcome(
            "INTERRUPTED",
            None,
            error_code="dispatch_deadline",
            message="Dispatch budget expired before sending",
        )
    if (
        not config.delivery_demo_mode
        or config.environment not in {"development", "test"}
        or not valid_demo_url(dispatch.url)
        or dispatch.url not in config.delivery_demo_urls
    ):
        return Outcome(
            "INTERRUPTED",
            None,
            error_code="destination_not_allowed",
            message="Destination is outside demo policy",
        )

    loop = asyncio.get_running_loop()
    started = loop.time()
    timeouts = httpx.Timeout(
        seconds,
        connect=min(seconds, config.delivery_http_connect),
        pool=min(seconds, config.delivery_http_pool),
    )
    try:
        async with (
            asyncio.timeout(seconds),
            client.stream(
                "POST",
                dispatch.url,
                json=dispatch.envelope,
                timeout=timeouts,
                follow_redirects=False,
                headers={
                    "X-Webhook-Event-Id": str(dispatch.event_id),
                    "X-Webhook-Delivery-Id": str(claim.delivery_id),
                    "X-Webhook-Attempt-Id": str(dispatch.attempt_id),
                },
            ) as response,
        ):
            status = response.status_code
    except (TimeoutError, httpx.TimeoutException):
        return Outcome(
            "FAILED",
            int((loop.time() - started) * 1000),
            error_code="http_timeout",
            message="HTTP delivery timed out",
        )
    except httpx.RequestError:
        return Outcome(
            "FAILED",
            int((loop.time() - started) * 1000),
            error_code="http_transport",
            message="HTTP transport failed",
        )
    elapsed = int((loop.time() - started) * 1000)
    if 200 <= status < 300:
        return Outcome("SUCCEEDED", elapsed, status)
    return Outcome(
        "FAILED",
        elapsed,
        status if 100 <= status <= 599 else None,
        "http_status",
        "Receiver did not return HTTP 2xx",
    )


async def process_message(
    sessions: SessionFactory,
    queue: Queue,
    client: httpx.AsyncClient,
    worker_id: str,
    config: DeliverySettings,
    message: Message,
) -> None:
    try:
        reference = Reference.parse(message.fields)
    except ValueError:
        logger.warning("malformed_notification entry_id=%s", message.entry_id)
        await queue.acknowledge(message.entry_id)
        return

    claim = await claim_delivery(sessions, reference, worker_id, config.delivery_processing_lease)
    if isinstance(claim, Disposition):
        if claim is Disposition.ACK:
            await queue.acknowledge(message.entry_id)
        return

    loop = asyncio.get_running_loop()
    starting = loop.time()
    dispatch = await start_attempt(sessions, claim, config)
    if isinstance(dispatch, Disposition):
        if dispatch is Disposition.ACK:
            logger.info("delivery_blocked delivery_id=%s", claim.delivery_id)
            await queue.acknowledge(message.entry_id)
        return

    seconds = min(
        config.delivery_http_deadline,
        dispatch.endpoint_timeout,
        config.delivery_processing_lease - config.delivery_lease_margin - (loop.time() - starting),
    )
    result = await send_http(client, claim, dispatch, config, seconds)
    if await finish_attempt(sessions, claim, dispatch, result):
        logger.info(
            "dispatch_complete event_id=%s delivery_id=%s attempt_id=%s outcome=%s",
            dispatch.event_id,
            claim.delivery_id,
            dispatch.attempt_id,
            result.outcome,
        )
        await queue.acknowledge(message.entry_id)
