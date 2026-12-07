import hashlib
import hmac
import re
import secrets
from uuid import uuid4

KEY_PATTERN = re.compile(r"^whe_([0-9a-f]{32})\.[A-Za-z0-9_-]{43}$")


def hash_key(api_key: str) -> str:
    return hashlib.sha256(api_key.encode("utf-8")).hexdigest()


def issue_key() -> tuple[str, str]:
    identifier = uuid4().hex
    return identifier, f"whe_{identifier}.{secrets.token_urlsafe(32)}"


def verify_key(api_key: str, expected_digest: str) -> bool:
    return hmac.compare_digest(hash_key(api_key), expected_digest)
