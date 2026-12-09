from hashlib import sha256
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, Request
from pydantic import AwareDatetime
from sqlalchemy import func, select

from app.api.dependencies import Paging, ProducerID, Session, missing
from app.delivery.dispatch import rejection
from app.delivery.scheduler import enqueue
from app.errors import APIError
from app.models import Attempt, Delivery, DeliveryStatus, Endpoint, Event, Replay
from app.repositories import page
from app.schemas import IDEMPOTENCY_PATTERN, AttemptView, DeliveryView, EventType, Page, ReplayView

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


@router.get("/dead-letter", response_model=Page[DeliveryView])
async def list_dead_letters(
    producer_id: ProducerID,
    session: Session,
    paging: Paging,
    endpoint_id: UUID | None = None,
    event_type: EventType | None = None,
    failure_reason: str | None = None,
    dead_letter_from: AwareDatetime | None = None,
    dead_letter_before: AwareDatetime | None = None,
    replay_eligible: bool | None = None,
) -> dict:
    query = (
        select(Delivery)
        .where(
            Delivery.producer_id == producer_id,
            Delivery.status == DeliveryStatus.DEAD_LETTER,
        )
        .order_by(Delivery.dead_letter_at.desc(), Delivery.id.desc())
    )
    if event_type is not None:
        query = query.join(Event, Event.id == Delivery.event_id).where(
            Event.event_type == event_type
        )
    if endpoint_id is not None:
        query = query.where(Delivery.endpoint_id == endpoint_id)
    if failure_reason is not None:
        query = query.where(Delivery.last_error == failure_reason)
    if dead_letter_from is not None:
        query = query.where(Delivery.dead_letter_at >= dead_letter_from)
    if dead_letter_before is not None:
        query = query.where(Delivery.dead_letter_at < dead_letter_before)
    if replay_eligible is not None:
        query = query.where(Delivery.replay_eligible == replay_eligible)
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


@router.post("/{delivery_id}/replay", response_model=ReplayView, status_code=202)
async def replay_delivery(
    delivery_id: UUID,
    producer_id: ProducerID,
    session: Session,
    request: Request,
    key: Annotated[
        str, Header(alias="Idempotency-Key", pattern=IDEMPOTENCY_PATTERN, max_length=128)
    ],
) -> Replay:
    fingerprint = sha256(f"replay:{delivery_id}".encode()).hexdigest()
    async with session.begin():
        job = await session.scalar(
            select(Delivery)
            .where(Delivery.id == delivery_id, Delivery.producer_id == producer_id)
            .with_for_update()
        )
        if job is None:
            raise missing("Delivery")
        previous = await session.scalar(
            select(Replay).where(Replay.delivery_id == delivery_id, Replay.idempotency_key == key)
        )
        if previous is not None:
            if previous.request_fingerprint != fingerprint:
                raise APIError(
                    409, "replay_key_conflict", "Replay key conflicts with an earlier request"
                )
            return previous
        if job.status != DeliveryStatus.DEAD_LETTER or not job.replay_eligible:
            raise APIError(409, "replay_ineligible", "Delivery is not eligible for replay")
        endpoint = await session.get(Endpoint, job.endpoint_id, with_for_update={"read": True})
        if rejection(job, endpoint, request.app.state.settings):
            raise APIError(409, "replay_destination", "Current destination policy prevents replay")
        job.replay_generation += 1
        job.generation_attempt_count = 0
        job.status = DeliveryStatus.PENDING
        now = await session.scalar(select(func.clock_timestamp()))
        job.next_attempt_at = now
        job.next_recovery_at = now
        publication = await enqueue(session, job)
        await session.flush()
        audit = Replay(
            delivery_id=job.id,
            replay_generation=job.replay_generation,
            requested_by=request.state.credential_id,
            idempotency_key=key,
            request_fingerprint=fingerprint,
            previous_failure_reason=job.last_error,
            previous_attempt_count=job.attempt_count,
            retry_budget=job.retry_budget,
            publication_id=publication.id,
        )
        job.last_error = None
        job.last_http_status = None
        job.last_attempt_id = None
        job.dead_letter_at = None
        job.replay_eligible = False
        session.add(audit)
        await session.flush()
    return audit


@router.get("/{delivery_id}/replays", response_model=Page[ReplayView])
async def list_replays(
    delivery_id: UUID,
    producer_id: ProducerID,
    session: Session,
    paging: Paging,
) -> dict:
    await owned_delivery(delivery_id, producer_id, session)
    query = (
        select(Replay)
        .where(Replay.delivery_id == delivery_id)
        .order_by(Replay.replay_generation.desc())
    )
    return {"items": await page(session, query, paging.limit, paging.offset), **vars(paging)}
