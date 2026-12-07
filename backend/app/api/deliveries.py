from uuid import UUID

from fastapi import APIRouter
from sqlalchemy import select

from app.api.dependencies import Paging, ProducerID, Session, missing
from app.models import Attempt, Delivery, DeliveryStatus
from app.repositories import page
from app.schemas import AttemptView, DeliveryView, Page

router = APIRouter(prefix="/deliveries", tags=["deliveries"])


async def owned_delivery(delivery_id: UUID, producer_id: UUID, session: Session) -> Delivery:
    delivery = await session.scalar(
        select(Delivery).where(Delivery.id == delivery_id, Delivery.producer_id == producer_id)
    )
    if delivery is None:
        raise missing("Delivery")
    return delivery


@router.get("", response_model=Page[DeliveryView])
async def list_deliveries(
    producer_id: ProducerID,
    session: Session,
    paging: Paging,
    status: DeliveryStatus | None = None,
    endpoint_id: UUID | None = None,
    event_id: UUID | None = None,
) -> dict:
    query = (
        select(Delivery)
        .where(Delivery.producer_id == producer_id)
        .order_by(Delivery.created_at.desc(), Delivery.id.desc())
    )
    if status is not None:
        query = query.where(Delivery.status == status)
    if endpoint_id is not None:
        query = query.where(Delivery.endpoint_id == endpoint_id)
    if event_id is not None:
        query = query.where(Delivery.event_id == event_id)
    return {"items": await page(session, query, paging.limit, paging.offset), **vars(paging)}


@router.get("/{delivery_id}", response_model=DeliveryView)
async def get_delivery(delivery_id: UUID, producer_id: ProducerID, session: Session) -> Delivery:
    return await owned_delivery(delivery_id, producer_id, session)


@router.get("/{delivery_id}/attempts", response_model=Page[AttemptView])
async def get_attempts(
    delivery_id: UUID, producer_id: ProducerID, session: Session, paging: Paging
) -> dict:
    await owned_delivery(delivery_id, producer_id, session)
    query = (
        select(Attempt).where(Attempt.delivery_id == delivery_id).order_by(Attempt.attempt_number)
    )
    return {"items": await page(session, query, paging.limit, paging.offset), **vars(paging)}
