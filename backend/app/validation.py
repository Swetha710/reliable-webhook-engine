import hashlib
import ipaddress
import json
import re
from typing import Any
from urllib.parse import urlsplit

MAX_PAYLOAD_BYTES = 64 * 1024
MAX_EVENT_BODY_BYTES = 128 * 1024
HOST_LABEL = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", re.ASCII)


def canonical_json(payload: dict[str, Any]) -> bytes:
    """Serialize JSON consistently while enforcing PostgreSQL JSONB representability."""
    pending: list[tuple[Any, int]] = [(payload, 0)]
    while pending:
        value, depth = pending.pop()
        if depth > 64:
            raise ValueError("JSON nesting exceeds 64 levels")
        if isinstance(value, str) and "\x00" in value:
            raise ValueError("JSON strings cannot contain NUL")
        if isinstance(value, dict):
            pending.extend((key, depth + 1) for key in value)
            pending.extend((item, depth + 1) for item in value.values())
        if isinstance(value, list):
            pending.extend((item, depth + 1) for item in value)
    try:
        encoded = json.dumps(
            payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode("utf-8")
    except (UnicodeError, ValueError) as exc:
        raise ValueError("Payload must contain valid JSONB values") from exc
    if len(encoded) > MAX_PAYLOAD_BYTES:
        raise ValueError("Canonical payload exceeds 64 KiB")
    return encoded


def fingerprint(event_type: str, canonical_payload: bytes) -> str:
    """Hash the validated ASCII event type, a newline, and the canonical JSON object."""
    return hashlib.sha256(event_type.encode("ascii") + b"\n" + canonical_payload).hexdigest()


def validate_endpoint_url(url: str, development_hosts: set[str]) -> None:
    if not url.isascii() or any(ord(char) <= 32 or ord(char) == 127 for char in url):
        raise ValueError("Use an ASCII URL without whitespace or controls")
    if "\\" in url or "#" in url:
        raise ValueError("Backslashes and fragments are forbidden")
    try:
        parsed = urlsplit(url)
        host, port = parsed.hostname, parsed.port
    except ValueError as exc:
        raise ValueError("Invalid URL authority") from exc
    if (
        parsed.scheme not in {"http", "https"}
        or not host
        or "@" in parsed.netloc
        or "%" in parsed.netloc
        or parsed.netloc.endswith(":")
        or (
            "[" in parsed.netloc
            and not re.fullmatch(r"\[[0-9A-Fa-f:.]+\](?::[0-9]+)?", parsed.netloc)
        )
        or port == 0
    ):
        raise ValueError("Use an absolute HTTP(S) URL without user information")
    if host in development_hosts:
        return
    if parsed.scheme != "https":
        raise ValueError("HTTPS is required")
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        labels = host.split(".")
        if (
            "[" in parsed.netloc
            or len(host) > 253
            or len(labels) < 2
            or not all(HOST_LABEL.fullmatch(label) for label in labels)
            or not re.fullmatch(r"[a-z][a-z0-9-]*", labels[-1])
            or labels[-1] in {"localhost", "local", "internal", "lan", "home", "onion"}
        ):
            raise ValueError("Use a public DNS host") from None
    else:
        if not address.is_global or address.is_multicast or getattr(address, "ipv4_mapped", None):
            raise ValueError("Use a public unicast address")
