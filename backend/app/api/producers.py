from uuid import UUID

from fastapi import APIRouter, Depends, Response
from sqlalchemy import func, select

from app.api.dependencies import Paging, Session, missing, require_admin
from app.models import Credential, Producer
from app.repositories import page
from app.schemas import (
    CredentialCreate,
    CredentialView,
    IssuedCredential,
    Page,
    ProducerCreate,
    ProducerPatch,
    ProducerView,
)
from app.security import hash_key, issue_key

router = APIRouter(
    prefix="/producers", tags=["producer administration"], dependencies=[Depends(require_admin)]
)


@router.post("", status_code=201, response_model=ProducerView)
async def create_producer(body: ProducerCreate, session: Session) -> Producer:
    async with session.begin():
        producer = Producer(**body.model_dump())
        session.add(producer)
        await session.flush()
    return producer


@router.get("", response_model=Page[ProducerView])
async def list_producers(session: Session, paging: Paging, is_active: bool | None = None) -> dict:
    query = select(Producer).order_by(Producer.created_at.desc(), Producer.id.desc())
    if is_active is not None:
        query = query.where(Producer.is_active == is_active)
    return {"items": await page(session, query, paging.limit, paging.offset), **vars(paging)}


@router.get("/{producer_id}", response_model=ProducerView)
async def get_producer(producer_id: UUID, session: Session) -> Producer:
    producer = await session.get(Producer, producer_id)
    if producer is None:
        raise missing("Producer")
    return producer


@router.patch("/{producer_id}", response_model=ProducerView)
async def patch_producer(producer_id: UUID, body: ProducerPatch, session: Session) -> Producer:
    async with session.begin():
        producer = await session.get(Producer, producer_id, with_for_update=True)
        if producer is None:
            raise missing("Producer")
        for field, value in body.model_dump(exclude_unset=True).items():
            setattr(producer, field, value)
        await session.flush()
        await session.refresh(producer)
    return producer


@router.post("/{producer_id}/credentials", status_code=201, response_model=IssuedCredential)
async def create_credential(
    producer_id: UUID, body: CredentialCreate, session: Session, response: Response
) -> IssuedCredential:
    identifier, api_key = issue_key()
    async with session.begin():
        if await session.get(Producer, producer_id) is None:
            raise missing("Producer")
        credential = Credential(
            producer_id=producer_id,
            key_identifier=identifier,
            key_hash=hash_key(api_key),
            expires_at=body.expires_at,
        )
        session.add(credential)
        await session.flush()
    response.headers["Cache-Control"] = "no-store"
    return IssuedCredential(
        **CredentialView.model_validate(credential).model_dump(), api_key=api_key
    )


@router.post("/{producer_id}/credentials/{credential_id}/revoke", response_model=CredentialView)
async def revoke_credential(producer_id: UUID, credential_id: UUID, session: Session) -> Credential:
    async with session.begin():
        credential = await session.scalar(
            select(Credential)
            .where(Credential.id == credential_id, Credential.producer_id == producer_id)
            .with_for_update()
        )
        if credential is None:
            raise missing("Credential")
        if credential.revoked_at is None:
            credential.is_active = False
            credential.revoked_at = func.now()
            await session.flush()
            await session.refresh(credential)
    return credential
