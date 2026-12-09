from uuid import UUID

from cryptography.fernet import InvalidToken
from sqlalchemy import func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from app.models import Endpoint, SigningKey
from app.signing import VerificationKey, vault


async def current_key(session: AsyncSession, endpoint_id: UUID) -> SigningKey | None:
    return await session.scalar(
        select(SigningKey).where(
            SigningKey.endpoint_id == endpoint_id,
            SigningKey.is_current,
            SigningKey.revoked_at.is_(None),
        )
    )


def unlocked_secret(master, key: SigningKey) -> bytes | None:
    if master is None:
        return None
    try:
        return vault(master, key.id, key.endpoint_id, key.encrypted_secret, decrypt=True)
    except (ValueError, InvalidToken):
        return None


def demo_lookup(sessions: async_sessionmaker[AsyncSession], master):
    """Shared database adapter for the isolated demo receiver only."""

    async def lookup(key_id: UUID) -> VerificationKey | None:
        async with sessions() as session:
            row = (
                await session.execute(
                    select(SigningKey, Endpoint.producer_id)
                    .join(Endpoint, Endpoint.id == SigningKey.endpoint_id)
                    .where(
                        SigningKey.id == key_id,
                        SigningKey.revoked_at.is_(None),
                        SigningKey.activated_at.is_not(None),
                        or_(SigningKey.is_current, SigningKey.accept_until > func.now()),
                    )
                )
            ).one_or_none()
            if row is None:
                return None
            key, producer_id = row
            secret = unlocked_secret(master, key)
            return VerificationKey(secret, producer_id, key.endpoint_id) if secret else None

    return lookup
