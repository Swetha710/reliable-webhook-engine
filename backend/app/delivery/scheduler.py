import logging
from uuid import UUID

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Delivery, DeliveryStatus, Outbox

logger = logging.getLogger(__name__)


async def latest_generation(session: AsyncSession, delivery_id: UUID) -> int | None:
    return await session.scalar(
        select(func.max(Outbox.generation)).where(Outbox.delivery_id == delivery_id)
    )


async def enqueue(session: AsyncSession, job: Delivery) -> Outbox:
    """Allocate the next publication while the caller holds the delivery row lock."""
    previous = await latest_generation(session, job.id)
    publication = Outbox(delivery_id=job.id, generation=0 if previous is None else previous + 1)
    session.add(publication)
    return publication


async def schedule_due(sessions: async_sessionmaker[AsyncSession], limit: int) -> int:
    async with sessions.begin() as session:
        jobs = (
            await session.scalars(
                select(Delivery)
                .where(
                    Delivery.status == DeliveryStatus.RETRY_SCHEDULED,
                    Delivery.next_attempt_at <= func.now(),
                )
                .order_by(Delivery.next_attempt_at, Delivery.id)
                .limit(limit)
                .with_for_update(skip_locked=True)
            )
        ).all()
        for job in jobs:
            job.status = DeliveryStatus.PENDING
            await enqueue(session, job)
    if jobs:
        logger.info("retry_scheduled_publications count=%s", len(jobs))
    return len(jobs)
