from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header
from sqlalchemy import select

from app.api.dependencies import Paging, ProducerID, Session, missing
from app.errors import APIError
from app.ingestion import IdempotencyConflict, accept_event
from app.models import Delivery, DeliveryStatus, Event
from app.repositories import page
from app.schemas import (
    IDEMPOTENCY_PATTERN,
    Acceptance,
    DeliveryView,
    EventCreate,
    EventType,
    EventView,
    Page,
)

router = APIRouter(prefix="/events", tags=["events"])


async def owned_event(event_id: UUID, producer_id: UUID, session: Session) -> Event:
    event = await session.scalar(
        select(Event).where(Event.id == event_id, Event.producer_id == producer_id)
    )
    if event is None:
        raise missing("Event")
    return event


@router.post("", status_code=202, response_model=Acceptance)
async def publish_event(
    body: EventCreate,
    producer_id: ProducerID,
    session: Session,
    idempotency_key: Annotated[
        str, Header(alias="Idempotency-Key", pattern=IDEMPOTENCY_PATTERN, max_length=128)
    ],
) -> Acceptance:
    """Accept an immutable event and durably schedule deliveries for current subscriptions."""
    try:
        return await accept_event(session, producer_id, idempotency_key, body)
    except IdempotencyConflict as exc:
        raise APIError(
            409, "idempotency_conflict", "Key already identifies a different event"
        ) from exc


@router.get("", response_model=Page[EventView])
async def list_events(
    producer_id: ProducerID, session: Session, paging: Paging, event_type: EventType | None = None
) -> dict:
    query = (
        select(Event)
        .where(Event.producer_id == producer_id)
        .order_by(Event.created_at.desc(), Event.id.desc())
    )
    if event_type is not None:
        query = query.where(Event.event_type == event_type)
    return {"items": await page(session, query, paging.limit, paging.offset), **vars(paging)}


@router.get("/{event_id}", response_model=EventView)
async def get_event(event_id: UUID, producer_id: ProducerID, session: Session) -> Event:
    return await owned_event(event_id, producer_id, session)


@router.get("/{event_id}/deliveries", response_model=Page[DeliveryView])
async def event_deliveries(
    event_id: UUID,
    producer_id: ProducerID,
    session: Session,
    paging: Paging,
    status: DeliveryStatus | None = None,
) -> dict:
    await owned_event(event_id, producer_id, session)
    query = (
        select(Delivery)
        .where(Delivery.event_id == event_id, Delivery.producer_id == producer_id)
        .order_by(Delivery.created_at.desc(), Delivery.id.desc())
    )
    if status is not None:
        query = query.where(Delivery.status == status)
    return {"items": await page(session, query, paging.limit, paging.offset), **vars(paging)}
