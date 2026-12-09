import hmac
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Annotated
from uuid import UUID

from fastapi import Depends, Query, Request, Security
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.errors import APIError
from app.models import Credential, Producer
from app.security import KEY_PATTERN, hash_key, verify_key

producer_bearer = HTTPBearer(auto_error=False, scheme_name="ProducerAPIKey")
admin_bearer = HTTPBearer(auto_error=False, scheme_name="AdminAPIKey")


async def get_session(request: Request) -> AsyncIterator[AsyncSession]:
    async with request.app.state.session_factory() as session:
        yield session


Session = Annotated[AsyncSession, Depends(get_session)]


async def require_admin(
    request: Request,
    auth: Annotated[HTTPAuthorizationCredentials | None, Security(admin_bearer)],
) -> None:
    key = request.app.state.settings.admin_api_key
    if (
        not auth
        or not key
        or not hmac.compare_digest(hash_key(auth.credentials), hash_key(key.get_secret_value()))
    ):
        raise APIError(401, "invalid_credentials", "Valid administrative credentials are required")


async def require_producer(
    request: Request,
    auth: Annotated[HTTPAuthorizationCredentials | None, Security(producer_bearer)],
) -> UUID:
    invalid = APIError(401, "invalid_credentials", "Valid producer credentials are required")
    match = KEY_PATTERN.fullmatch(auth.credentials) if auth else None
    if not match or not auth:
        raise invalid
    # Close the credential lookup transaction before entering the write transaction.
    async with request.app.state.session_factory() as session:
        row = (
            await session.execute(
                select(Credential, Producer.is_active)
                .join(Producer, Producer.id == Credential.producer_id)
                .where(Credential.key_identifier == match[1])
            )
        ).one_or_none()
        if row is None:
            raise invalid
        credential, producer_active = row
        if (
            not verify_key(auth.credentials, credential.key_hash)
            or not credential.is_active
            or credential.revoked_at is not None
            or (credential.expires_at and credential.expires_at <= datetime.now(UTC))
        ):
            raise invalid
        if not producer_active:
            raise APIError(403, "producer_inactive", "Producer is inactive")
        request.state.credential_id = credential.id
        return credential.producer_id


ProducerID = Annotated[UUID, Depends(require_producer)]


@dataclass(frozen=True)
class Pagination:
    limit: Annotated[int, Query(ge=1, le=100)] = 50
    offset: Annotated[int, Query(ge=0, le=100_000)] = 0


Paging = Annotated[Pagination, Depends()]


def missing(resource: str) -> APIError:
    return APIError(404, "not_found", f"{resource} not found")
