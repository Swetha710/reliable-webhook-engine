from datetime import timedelta
from typing import Annotated
from uuid import UUID, uuid4

from fastapi import APIRouter, Query, Request, Response
from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import insert

from app.api.dependencies import Paging, ProducerID, Session, missing
from app.errors import APIError
from app.models import Endpoint, SigningKey, Subscription
from app.repositories import page
from app.schemas import (
    EndpointCreate,
    EndpointPatch,
    EndpointView,
    EventType,
    IssuedSigningKey,
    Page,
    SigningKeyView,
    SubscriptionCreate,
    SubscriptionView,
)
from app.signing import new_secret, vault
from app.signing_keys import current_key, unlocked_secret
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


@router.get("/{endpoint_id}/signing-keys", response_model=Page[SigningKeyView])
async def list_signing_keys(
    endpoint_id: UUID, producer_id: ProducerID, session: Session, paging: Paging
) -> dict:
    await owned_endpoint(session, producer_id, endpoint_id)
    query = (
        select(SigningKey)
        .where(SigningKey.endpoint_id == endpoint_id)
        .order_by(SigningKey.version.desc())
    )
    return {"items": await page(session, query, paging.limit, paging.offset), **vars(paging)}


@router.post("/{endpoint_id}/signing-keys", response_model=IssuedSigningKey, status_code=201)
async def provision_signing_key(
    endpoint_id: UUID,
    producer_id: ProducerID,
    session: Session,
    request: Request,
    response: Response,
) -> IssuedSigningKey:
    async with session.begin():
        await owned_endpoint(session, producer_id, endpoint_id, lock=True)
        master = request.app.state.settings.signing_master_key
        material, key_id = new_secret(), uuid4()
        try:
            if master is None:
                raise ValueError
            encrypted = vault(master, key_id, endpoint_id, material)
        except ValueError as exc:
            raise APIError(503, "signing_vault_unavailable", "Signing vault unavailable") from exc
        latest = await session.scalar(
            select(func.max(SigningKey.version)).where(SigningKey.endpoint_id == endpoint_id)
        )
        key = SigningKey(
            id=key_id,
            endpoint_id=endpoint_id,
            version=(latest or 0) + 1,
            encrypted_secret=encrypted,
            created_by=request.state.credential_id,
        )
        session.add(key)
        await session.flush()
    response.headers["Cache-Control"] = "no-store"
    return IssuedSigningKey(
        **SigningKeyView.model_validate(key).model_dump(), secret=material.hex()
    )


@router.post("/{endpoint_id}/signing-keys/{key_id}/activate", response_model=SigningKeyView)
async def activate_signing_key(
    endpoint_id: UUID,
    key_id: UUID,
    producer_id: ProducerID,
    session: Session,
    request: Request,
    overlap_seconds: Annotated[int, Query(ge=0, le=86400)] = 300,
):
    async with session.begin():
        await owned_endpoint(session, producer_id, endpoint_id, lock=True)
        key = await session.scalar(
            select(SigningKey).where(
                SigningKey.endpoint_id == endpoint_id,
                SigningKey.id == key_id,
            )
        )
        if not key:
            raise missing("Signing key")
        if key.is_current:
            return key
        newest_activated = await session.scalar(
            select(func.max(SigningKey.version)).where(
                SigningKey.endpoint_id == endpoint_id,
                SigningKey.activated_at.is_not(None),
            )
        )
        if key.revoked_at is not None or key.version <= (newest_activated or 0):
            raise APIError(409, "signing_key_ineligible", "Signing key cannot be activated")
        if unlocked_secret(request.app.state.settings.signing_master_key, key) is None:
            raise APIError(503, "signing_vault_unavailable", "Signing vault unavailable")
        now = await session.scalar(select(func.clock_timestamp()))
        previous = await current_key(session, endpoint_id)
        if previous:
            previous.is_current = False
            previous.accept_until = now + timedelta(seconds=overlap_seconds)
            await session.flush()
        key.is_current = True
        key.activated_at = now
        key.activated_by = request.state.credential_id
    return key


@router.delete("/{endpoint_id}/signing-keys/{key_id}", response_model=SigningKeyView)
async def revoke_signing_key(
    endpoint_id: UUID, key_id: UUID, producer_id: ProducerID, session: Session, request: Request
):
    async with session.begin():
        await owned_endpoint(session, producer_id, endpoint_id, lock=True)
        key = await session.scalar(
            select(SigningKey).where(SigningKey.endpoint_id == endpoint_id, SigningKey.id == key_id)
        )
        if key is None:
            raise missing("Signing key")
        if key.revoked_at is None:
            key.is_current = False
            key.revoked_at = await session.scalar(select(func.clock_timestamp()))
            key.revoked_by = request.state.credential_id
    return key
