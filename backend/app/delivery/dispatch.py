import asyncio
import json
import logging
from dataclasses import dataclass, field
from datetime import timedelta
from enum import Enum
from uuid import UUID, uuid4

import httpx
from redis.exceptions import RedisError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.config import Settings
from app.delivery.config import DeliverySettings
from app.delivery.limits import Bucket, acquire
from app.delivery.outbound import allowed_destination
from app.delivery.retry import (
    HORIZON,
    http_failure,
    network_failure,
    remaining_budget,
    replayable,
    retry_after,
    retry_delay,
)
from app.delivery.scheduler import latest_generation
from app.delivery.streams import Message, RedisStreams, Reference
from app.models import Attempt, Delivery, DeliveryStatus, Endpoint, Event, Outbox
from app.signing import signed_headers
from app.signing_keys import current_key, unlocked_secret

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
    key_id: UUID
    producer_id: UUID
    endpoint_id: UUID
    secret: bytes = field(repr=False)


@dataclass(frozen=True, slots=True)
class Outcome:
    outcome: str
    duration_ms: int | None
    status_code: int | None = None
    error_code: str | None = None
    message: str | None = None
    retryable: bool = False
    retry_after_header: str | None = None


def release_claim(job: Delivery) -> None:
    job.claimed_by = None
    job.claimed_at = None
    job.lease_expires_at = None
    job.claim_token = None


def terminal(job: Delivery, error: str | None, now) -> None:
    job.status = DeliveryStatus.DEAD_LETTER if error else DeliveryStatus.DELIVERED
    job.last_error = error
    job.next_attempt_at = None
    job.dead_letter_at = now if error else None
    job.replay_eligible = replayable(error)
    release_claim(job)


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
        if (
            job.status == DeliveryStatus.RETRY_SCHEDULED
            or reference.generation != await latest_generation(session, job.id)
        ):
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
                previous.failure_classification = "uncertain"
                job.last_attempt_id = previous.id
                job.last_http_status = None
                if not remaining_budget(job.retry_budget, job.generation_attempt_count):
                    previous.retry_decision = "DEAD_LETTER"
                    terminal(job, "attempt_budget_exhausted", now)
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


def rejection(job: Delivery, endpoint: Endpoint, config: Settings) -> str | None:
    if not endpoint.is_active:
        return "endpoint_inactive"
    if job.destination_url is None:
        return "destination_snapshot_missing"
    if job.destination_url != endpoint.url:
        return "destination_changed"
    if not allowed_destination(config, job.destination_url):
        return "destination_not_allowed"
    return None


async def preflight(
    sessions: SessionFactory,
    claim: Claim,
    config: DeliverySettings,
) -> list[Bucket] | Disposition:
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
            return Disposition.WAIT
        endpoint = await session.get(Endpoint, job.endpoint_id, with_for_update={"read": True})
        error = rejection(job, endpoint, config)
        if error:
            terminal(job, error, now)
            return Disposition.ACK
        prefix = config.delivery_rate_namespace
        try:
            buckets = [
                Bucket(
                    f"{prefix}:endpoint:{job.producer_id}:{endpoint.id}",
                    endpoint.rate_limit_per_second,
                    endpoint.burst_capacity,
                )
            ]
        except ValueError:
            terminal(job, "invalid_rate_configuration", now)
            return Disposition.ACK
        if config.delivery_producer_rate is not None and config.delivery_producer_burst is not None:
            buckets.append(
                Bucket(
                    f"{prefix}:producer:{job.producer_id}",
                    config.delivery_producer_rate,
                    config.delivery_producer_burst,
                )
            )
        if config.delivery_global_rate is not None and config.delivery_global_burst is not None:
            buckets.append(
                Bucket(
                    f"{prefix}:global", config.delivery_global_rate, config.delivery_global_burst
                )
            )
        return buckets


async def defer_rate_limit(
    sessions: SessionFactory,
    claim: Claim,
    seconds: float,
    reason: str,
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
        job.status = DeliveryStatus.RETRY_SCHEDULED
        job.next_attempt_at = now + timedelta(seconds=seconds)
        job.deferral_reason = reason
        job.rate_limit_deferrals += 1
        release_claim(job)
    logger.info(
        "send_deferred delivery_id=%s reason=%s delay=%s", claim.delivery_id, reason, seconds
    )
    return True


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
        if error is None and not remaining_budget(job.retry_budget, job.generation_attempt_count):
            error = "attempt_budget_exhausted"
        if error:
            terminal(job, error, now)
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
        key = await current_key(session, endpoint.id)
        secret = unlocked_secret(config.signing_master_key, key) if key else None
        if not secret:
            terminal(job, "signing_key_unavailable", now)
            return Disposition.ACK
        event = await session.get(Event, job.event_id)
        job.deferral_reason = None
        job.lease_expires_at = now + timedelta(seconds=config.delivery_processing_lease)
        job.attempt_count += 1
        job.generation_attempt_count += 1
        attempt = Attempt(
            id=uuid4(),
            delivery_id=job.id,
            attempt_number=job.attempt_count,
            replay_generation=job.replay_generation,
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
            key.id,
            job.producer_id,
            endpoint.id,
            secret,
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
        job.last_attempt_id = attempt.id
        job.last_http_status = result.status_code
        remaining = remaining_budget(job.retry_budget, job.generation_attempt_count)
        delay = None
        if result.outcome == "SUCCEEDED":
            attempt.retry_decision = "NONE"
            terminal(job, None, now)
            job.delivered_at = now
        else:
            attempt.failure_classification = "transient" if result.retryable else "permanent"
            minimum = retry_after(result.retry_after_header, now)
            if result.retryable and remaining and minimum <= HORIZON:
                delay = retry_delay(
                    job.generation_attempt_count,
                    job.retry_initial,
                    job.retry_maximum,
                    minimum,
                )
                attempt.retry_decision = "RETRY_SCHEDULED"
                attempt.retry_at = now + timedelta(seconds=delay)
                job.status = DeliveryStatus.RETRY_SCHEDULED
                job.next_attempt_at = attempt.retry_at
                job.last_error = result.error_code
                release_claim(job)
            else:
                reason = result.error_code
                if result.retryable:
                    reason = (
                        "retry_after_horizon" if minimum > HORIZON else "attempt_budget_exhausted"
                    )
                attempt.retry_decision = "DEAD_LETTER"
                terminal(job, reason, now)
        log_data = (
            job.id,
            attempt.attempt_number,
            job.replay_generation,
            attempt.failure_classification,
            attempt.retry_decision,
            remaining,
            attempt.retry_at,
            delay,
            job.last_error if job.status == DeliveryStatus.DEAD_LETTER else None,
        )
    logger.info(
        "delivery_outcome delivery_id=%s attempt=%s replay_generation=%s failure_class=%s "
        "decision=%s remaining=%s retry_at=%s retry_delay=%s dead_letter_reason=%s",
        *log_data,
    )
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
    if not allowed_destination(config, dispatch.url):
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
    body = json.dumps(dispatch.envelope, separators=(",", ":"), ensure_ascii=False).encode("utf-8")
    headers = signed_headers(
        dispatch.secret,
        (
            dispatch.event_id,
            claim.delivery_id,
            dispatch.attempt_id,
            dispatch.key_id,
            dispatch.producer_id,
            dispatch.endpoint_id,
        ),
        body,
    )
    try:
        async with (
            asyncio.timeout(seconds),
            client.stream(
                "POST",
                dispatch.url,
                content=body,
                timeout=timeouts,
                follow_redirects=False,
                headers=headers,
            ) as response,
        ):
            status = response.status_code
            header = response.headers.get("Retry-After") if status in {429, 503} else None
    except (TimeoutError, httpx.RequestError, httpx.InvalidURL) as exc:
        failure = network_failure(exc)
        return Outcome(
            "FAILED",
            int((loop.time() - started) * 1000),
            error_code=failure.code,
            message=failure.message,
            retryable=failure.retryable,
        )
    elapsed = int((loop.time() - started) * 1000)
    failure = http_failure(status)
    if failure is None:
        return Outcome("SUCCEEDED", elapsed, status)
    return Outcome(
        "FAILED",
        elapsed,
        status if 100 <= status <= 599 else None,
        failure.code,
        failure.message,
        failure.retryable,
        header,
    )


async def process_message(
    sessions: SessionFactory,
    queue: RedisStreams,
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

    buckets = await preflight(sessions, claim, config)
    if isinstance(buckets, Disposition):
        if buckets is Disposition.ACK:
            await queue.acknowledge(message.entry_id)
        return
    reason = "rate_limited"
    try:
        delay = await acquire(queue.client, buckets)
    except RedisError:
        delay, reason = 1.0, "limiter_unavailable"
    if delay:
        if await defer_rate_limit(sessions, claim, delay, reason):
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
