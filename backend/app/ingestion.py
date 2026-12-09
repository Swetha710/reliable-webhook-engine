from uuid import UUID

from sqlalchemy import func, insert, literal, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from app.models import Delivery, Event, Outbox
from app.repositories import matching_endpoints
from app.schemas import Acceptance, EventCreate
from app.validation import canonical_json, fingerprint


class IdempotencyConflict(Exception):
    """The key already identifies a different event request."""


async def accept_event(
    session: AsyncSession, producer_id: UUID, key: str, submitted: EventCreate
) -> Acceptance:
    """Commit the event, fan-out and outbox together before returning acceptance."""
    digest = fingerprint(submitted.event_type, canonical_json(submitted.data))
    async with session.begin():
        event = await session.scalar(
            pg_insert(Event)
            .values(
                producer_id=producer_id,
                event_type=submitted.event_type,
                payload=submitted.data,
                idempotency_key=key,
                payload_hash=digest,
            )
            .on_conflict_do_nothing(constraint="uq_events_producer_key")
            .returning(Event)
        )
        if event is None:
            # Under READ COMMITTED the next command can see the committed winner.
            event = (
                await session.scalars(
                    select(Event).where(
                        Event.producer_id == producer_id, Event.idempotency_key == key
                    )
                )
            ).one()
            if event.payload_hash != digest:
                raise IdempotencyConflict
        else:
            targets = matching_endpoints(producer_id, submitted.event_type).subquery()
            await session.execute(
                insert(Delivery).from_select(
                    [
                        "producer_id",
                        "event_id",
                        "endpoint_id",
                        "destination_url",
                        "retry_budget",
                        "retry_initial",
                        "retry_maximum",
                    ],
                    select(
                        literal(producer_id),
                        literal(event.id),
                        targets.c.id,
                        targets.c.url,
                        targets.c.max_attempts,
                        targets.c.initial_retry_delay_seconds,
                        targets.c.max_retry_delay_seconds,
                    ),
                )
            )
            await session.execute(
                insert(Outbox).from_select(
                    ["delivery_id"], select(Delivery.id).where(Delivery.event_id == event.id)
                )
            )
        delivery_count = await session.scalar(
            select(func.count()).select_from(Delivery).where(Delivery.event_id == event.id)
        )
        result = Acceptance(
            event_id=event.id,
            event_type=event.event_type,
            delivery_count=delivery_count or 0,
            created_at=event.created_at,
        )
    return result
