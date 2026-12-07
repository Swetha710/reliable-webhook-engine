from uuid import UUID

from fastapi import APIRouter, Request, Response
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert

from app.api.dependencies import Paging, ProducerID, Session, missing
from app.errors import APIError
from app.models import Endpoint, Subscription
from app.repositories import page
from app.schemas import (
    EndpointCreate,
    EndpointPatch,
    EndpointView,
    EventType,
    Page,
    SubscriptionCreate,
    SubscriptionView,
)
from app.validation import validate_endpoint_url

router = APIRouter(prefix="/endpoints", tags=["endpoints and subscriptions"])


async def owned_endpoint(
    session: Session, producer_id: UUID, endpoint_id: UUID, *, lock: bool = False
) -> Endpoint:
    query = select(Endpoint).where(Endpoint.id == endpoint_id, Endpoint.producer_id == producer_id)
    if lock:
        query = query.with_for_update()
    endpoint = await session.scalar(query)
    if endpoint is None:
        raise missing("Endpoint")
    return endpoint


def validate_url(url: str, request: Request) -> None:
    try:
        validate_endpoint_url(url, request.app.state.settings.development_endpoint_hosts)
    except ValueError as exc:
        raise APIError(422, "invalid_endpoint_url", str(exc)) from exc


@router.post("", status_code=201, response_model=EndpointView)
async def create_endpoint(
    body: EndpointCreate, request: Request, producer_id: ProducerID, session: Session
) -> Endpoint:
    validate_url(body.url, request)
    async with session.begin():
        endpoint = Endpoint(producer_id=producer_id, **body.model_dump())
        session.add(endpoint)
        await session.flush()
    return endpoint


@router.get("", response_model=Page[EndpointView])
async def list_endpoints(
    producer_id: ProducerID, session: Session, paging: Paging, is_active: bool | None = None
) -> dict:
    query = (
        select(Endpoint)
        .where(Endpoint.producer_id == producer_id)
        .order_by(Endpoint.created_at.desc(), Endpoint.id.desc())
    )
    if is_active is not None:
        query = query.where(Endpoint.is_active == is_active)
    return {"items": await page(session, query, paging.limit, paging.offset), **vars(paging)}


@router.get("/{endpoint_id}", response_model=EndpointView)
async def get_endpoint(endpoint_id: UUID, producer_id: ProducerID, session: Session) -> Endpoint:
    return await owned_endpoint(session, producer_id, endpoint_id)


@router.patch("/{endpoint_id}", response_model=EndpointView)
async def patch_endpoint(
    endpoint_id: UUID,
    body: EndpointPatch,
    request: Request,
    producer_id: ProducerID,
    session: Session,
) -> Endpoint:
    changes = body.model_dump(exclude_unset=True)
    if "url" in changes:
        validate_url(changes["url"], request)
    async with session.begin():
        endpoint = await owned_endpoint(session, producer_id, endpoint_id, lock=True)
        initial_delay = changes.get(
            "initial_retry_delay_seconds", endpoint.initial_retry_delay_seconds
        )
        max_delay = changes.get("max_retry_delay_seconds", endpoint.max_retry_delay_seconds)
        if initial_delay > max_delay:
            raise APIError(422, "invalid_retry_delays", "Initial delay exceeds the maximum delay")
        for field, value in changes.items():
            setattr(endpoint, field, value)
        await session.flush()
        await session.refresh(endpoint)
    return endpoint


@router.post("/{endpoint_id}/subscriptions", status_code=201, response_model=SubscriptionView)
async def create_subscription(
    endpoint_id: UUID, body: SubscriptionCreate, producer_id: ProducerID, session: Session
) -> Subscription:
    async with session.begin():
        await owned_endpoint(session, producer_id, endpoint_id)
        subscription = await session.scalar(
            insert(Subscription)
            .values(endpoint_id=endpoint_id, **body.model_dump())
            .on_conflict_do_nothing(constraint="uq_subscriptions_endpoint_type")
            .returning(Subscription)
        )
        if subscription is None:
            raise APIError(409, "subscription_exists", "Endpoint already has this subscription")
    return subscription


@router.get("/{endpoint_id}/subscriptions", response_model=Page[SubscriptionView])
async def list_subscriptions(
    endpoint_id: UUID,
    producer_id: ProducerID,
    session: Session,
    paging: Paging,
    is_active: bool | None = None,
    event_type: EventType | None = None,
) -> dict:
    await owned_endpoint(session, producer_id, endpoint_id)
    query = (
        select(Subscription)
        .where(Subscription.endpoint_id == endpoint_id)
        .order_by(Subscription.created_at.desc(), Subscription.id.desc())
    )
    if is_active is not None:
        query = query.where(Subscription.is_active == is_active)
    if event_type is not None:
        query = query.where(Subscription.event_type == event_type)
    return {"items": await page(session, query, paging.limit, paging.offset), **vars(paging)}


@router.delete("/{endpoint_id}/subscriptions/{subscription_id}", status_code=204)
async def delete_subscription(
    endpoint_id: UUID, subscription_id: UUID, producer_id: ProducerID, session: Session
) -> Response:
    async with session.begin():
        await owned_endpoint(session, producer_id, endpoint_id)
        subscription = await session.scalar(
            select(Subscription)
            .where(Subscription.id == subscription_id, Subscription.endpoint_id == endpoint_id)
            .with_for_update()
        )
        if subscription is None:
            raise missing("Subscription")
        await session.delete(subscription)
    return Response(status_code=204)
