import hashlib
import hmac
import json
import re
import secrets
import time
from dataclasses import dataclass, field
from uuid import UUID

from cryptography.fernet import Fernet

IDENTITIES = ("Event-Id", "Delivery-Id", "Attempt-Id", "Key-Id", "Producer-Id", "Endpoint-Id")
SIGNATURE = re.compile(r"v1=[0-9a-f]{64}", re.ASCII)
TIMESTAMP = re.compile(r"[1-9][0-9]{0,11}", re.ASCII)


@dataclass(frozen=True, slots=True)
class VerificationKey:
    secret: bytes = field(repr=False)
    producer_id: UUID
    endpoint_id: UUID


def new_secret() -> bytes:
    return secrets.token_bytes(32)


def vault(master, key_id: UUID, endpoint_id: UUID, material: bytes, *, decrypt=False) -> bytes:
    context = key_id.bytes + endpoint_id.bytes
    cipher = Fernet(master.get_secret_value())
    if not decrypt:
        return cipher.encrypt(context + material)
    value = cipher.decrypt(material)
    if len(value) != 64 or not hmac.compare_digest(value[:32], context):
        raise ValueError("Signing key context mismatch")
    return value[32:]


def signature(secret: bytes, timestamp: str, identities: tuple, body: bytes) -> str:
    prefix = "\n".join(("v1", timestamp, *map(str, identities), "")).encode("ascii")
    return "v1=" + hmac.new(secret, prefix + body, hashlib.sha256).hexdigest()


def signed_headers(secret: bytes, identities: tuple, body: bytes, now: int | None = None) -> dict:
    timestamp = str(int(time.time()) if now is None else now)
    return {
        "Content-Type": "application/json",
        **{
            f"X-Webhook-{label}": str(value)
            for label, value in zip(
                IDENTITIES,
                identities,
                strict=True,
            )
        },
        "X-Webhook-Timestamp": timestamp,
        "X-Webhook-Signature": signature(secret, timestamp, identities, body),
    }


def verify(headers, body: bytes, key: VerificationKey, now: int, tolerance: int) -> UUID:
    try:
        timestamp = headers["X-Webhook-Timestamp"]
        submitted = headers["X-Webhook-Signature"]
        fields = tuple(headers[f"X-Webhook-{label}"] for label in IDENTITIES)
        identities = tuple(UUID(value) for value in fields)
        if (
            fields != tuple(map(str, identities))
            or not TIMESTAMP.fullmatch(timestamp)
            or abs(now - int(timestamp)) > tolerance
            or not SIGNATURE.fullmatch(submitted)
            or identities[4:] != (key.producer_id, key.endpoint_id)
            or not hmac.compare_digest(
                signature(key.secret, timestamp, identities, body), submitted
            )
        ):
            raise ValueError
        envelope = json.loads(body)
        if envelope["id"] != fields[0]:
            raise ValueError
    except (KeyError, TypeError, ValueError, RecursionError) as exc:
        raise ValueError("Invalid webhook signature or envelope") from exc
    return identities[0]
