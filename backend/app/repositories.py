from collections.abc import Sequence
from uuid import UUID

from sqlalchemy import Select, and_, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Endpoint, Subscription


async def page[T](
    session: AsyncSession, query: Select[tuple[T]], limit: int, offset: int
) -> Sequence[T]:
    return (await session.scalars(query.limit(limit).offset(offset))).all()


def matching_endpoints(
    producer_id: UUID, event_type: str
) -> Select[tuple[UUID, str, int, int, int]]:
    return (
        select(
            Endpoint.id,
            Endpoint.url,
            Endpoint.max_attempts,
            Endpoint.initial_retry_delay_seconds,
            Endpoint.max_retry_delay_seconds,
        )
        .join(
            Subscription,
            and_(Subscription.endpoint_id == Endpoint.id, Subscription.is_active.is_(True)),
        )
        .where(
            Endpoint.producer_id == producer_id,
            Endpoint.is_active.is_(True),
            Subscription.event_type == event_type,
        )
    )
