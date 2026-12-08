import asyncio
import logging
from dataclasses import dataclass
from datetime import timedelta
from uuid import UUID, uuid4

from redis.exceptions import RedisError
from sqlalchemy import and_, func, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.delivery.config import DeliverySettings
from app.delivery.streams import Queue, Reference
from app.models import Delivery, DeliveryStatus, Outbox, PublicationStatus

logger = logging.getLogger(__name__)
SessionFactory = async_sessionmaker[AsyncSession]


@dataclass(frozen=True, slots=True)
class Publication:
    reference: Reference
    token: UUID


async def claim_publications(
    sessions: SessionFactory, relay_id: str, limit: int, lease_seconds: float
) -> list[Publication]:
    async with sessions.begin() as session:
        now = await session.scalar(select(func.clock_timestamp()))
        rows = await session.scalars(
            select(Outbox)
            .where(
                Outbox.message_type == "delivery.requested",
                or_(
                    and_(
                        Outbox.publication_status == PublicationStatus.PENDING,
                        Outbox.next_attempt_at <= now,
                    ),
                    and_(
                        Outbox.publication_status == PublicationStatus.PROCESSING,
                        or_(Outbox.lease_expires_at.is_(None), Outbox.lease_expires_at <= now),
                    ),
                ),
            )
            .order_by(Outbox.next_attempt_at, Outbox.id)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        claims = []
        for row in rows:
            token = uuid4()
            row.publication_status = PublicationStatus.PROCESSING
            row.publication_attempt_count += 1
            row.claimed_by = relay_id
            row.claimed_at = now
            row.lease_expires_at = now + timedelta(seconds=lease_seconds)
            row.claim_token = token
            claims.append(Publication(Reference(row.delivery_id, row.id, row.generation), token))
    return claims


async def finish_publication(
    sessions: SessionFactory,
    claim: Publication,
    entry_id: str | None,
    retry_seconds: float,
) -> bool:
    values = {
        "claimed_by": None,
        "claimed_at": None,
        "lease_expires_at": None,
        "claim_token": None,
    }
    if entry_id is None:
        values.update(
            publication_status=PublicationStatus.PENDING,
            next_attempt_at=func.clock_timestamp() + timedelta(seconds=retry_seconds),
            last_error="redis_unavailable",
        )
    else:
        values.update(
            publication_status=PublicationStatus.PUBLISHED,
            stream_entry_id=entry_id,
            published_at=func.clock_timestamp(),
            last_error=None,
        )
    async with sessions.begin() as session:
        applied = await session.scalar(
            update(Outbox)
            .where(
                Outbox.id == claim.reference.outbox_id,
                Outbox.publication_status == PublicationStatus.PROCESSING,
                Outbox.claim_token == claim.token,
                Outbox.lease_expires_at > func.clock_timestamp(),
            )
            .values(**values)
            .returning(Outbox.id)
        )
    return applied is not None


async def relay_once(
    sessions: SessionFactory, queue: Queue, relay_id: str, config: DeliverySettings
) -> bool:
    """Publish one bounded claim batch. Report a broker failure after scheduling retries."""
    claims = await claim_publications(
        sessions, relay_id, config.delivery_batch_size, config.delivery_outbox_lease
    )

    async def publish(claim: Publication) -> bool:
        try:
            entry_id = await queue.publish(claim.reference)
        except RedisError as exc:
            await finish_publication(sessions, claim, None, config.delivery_publication_retry)
            logger.warning(
                "publication_retry outbox_id=%s error=%s",
                claim.reference.outbox_id,
                type(exc).__name__,
            )
            return False
        if not await finish_publication(
            sessions, claim, entry_id, config.delivery_publication_retry
        ):
            logger.warning("publication_claim_lost outbox_id=%s", claim.reference.outbox_id)
        return True

    results = await asyncio.gather(*(publish(claim) for claim in claims), return_exceptions=True)
    for result in results:
        if isinstance(result, BaseException):
            raise result
    return all(results)


@dataclass(frozen=True, slots=True)
class RecoveryProbe:
    delivery_id: UUID
    latest: Reference | None
    entry_id: str | None


async def recovery_candidates(
    sessions: SessionFactory, limit: int, grace_seconds: float, interval_seconds: float
) -> list[RecoveryProbe]:
    latest = (
        select(Outbox.id)
        .where(Outbox.delivery_id == Delivery.id)
        .order_by(Outbox.generation.desc())
        .limit(1)
        .correlate(Delivery)
        .scalar_subquery()
    )
    async with sessions.begin() as session:
        now = await session.scalar(select(func.clock_timestamp()))
        candidates = await session.execute(
            select(Delivery, Outbox)
            .outerjoin(Outbox, Outbox.id == latest)
            .where(
                Delivery.next_recovery_at <= now,
                or_(
                    and_(
                        Delivery.status == DeliveryStatus.PENDING,
                        Delivery.next_attempt_at <= now,
                    ),
                    and_(
                        Delivery.status == DeliveryStatus.PROCESSING,
                        or_(Delivery.lease_expires_at.is_(None), Delivery.lease_expires_at <= now),
                    ),
                ),
                or_(
                    Outbox.id.is_(None),
                    and_(
                        Outbox.publication_status == PublicationStatus.PUBLISHED,
                        or_(
                            Outbox.published_at.is_(None),
                            Outbox.published_at <= now - timedelta(seconds=grace_seconds),
                        ),
                    ),
                ),
            )
            .order_by(Delivery.next_recovery_at, Delivery.id)
            .limit(limit)
            .with_for_update(of=Delivery, skip_locked=True)
        )
        probes = []
        for job, row in candidates:
            job.next_recovery_at = now + timedelta(seconds=interval_seconds)
            reference = Reference(job.id, row.id, row.generation) if row else None
            probes.append(RecoveryProbe(job.id, reference, row.stream_entry_id if row else None))
    return probes


async def schedule_recovery(sessions: SessionFactory, probe: RecoveryProbe) -> bool:
    async with sessions.begin() as session:
        job = await session.get(Delivery, probe.delivery_id, with_for_update=True)
        now = await session.scalar(select(func.clock_timestamp()))
        if job is None or not (
            job.status == DeliveryStatus.PENDING
            and job.next_attempt_at is not None
            and job.next_attempt_at <= now
            or job.status == DeliveryStatus.PROCESSING
            and (job.lease_expires_at is None or job.lease_expires_at <= now)
        ):
            return False
        latest = await session.scalar(
            select(Outbox)
            .where(Outbox.delivery_id == job.id)
            .order_by(Outbox.generation.desc())
            .limit(1)
        )
        if (latest is None) != (probe.latest is None):
            return False
        if latest and (
            latest.id != probe.latest.outbox_id
            or latest.publication_status != PublicationStatus.PUBLISHED
            or latest.stream_entry_id != probe.entry_id
        ):
            return False
        session.add(Outbox(delivery_id=job.id, generation=latest.generation + 1 if latest else 0))
    logger.info("publication_recovered delivery_id=%s", probe.delivery_id)
    return True


async def recover_notifications(
    sessions: SessionFactory, queue: Queue, config: DeliverySettings
) -> int:
    await queue.initialize()
    probes = await recovery_candidates(
        sessions,
        config.delivery_recovery_batch_size,
        config.delivery_notification_grace,
        config.delivery_recovery_interval,
    )
    count = 0
    for probe in probes:
        if probe.entry_id and probe.latest and await queue.available(probe.entry_id, probe.latest):
            continue
        count += await schedule_recovery(sessions, probe)
    return count
