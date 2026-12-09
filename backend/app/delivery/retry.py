import random
import socket
import ssl
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime

import httpx

HORIZON = 86_400


@dataclass(frozen=True)
class Failure:
    code: str
    message: str
    retryable: bool


def http_failure(status: int) -> Failure | None:
    if 200 <= status < 300:
        return None
    if status == 408 or status == 429 or 500 <= status <= 599:
        return Failure("http_status", "Receiver returned a retryable HTTP status", True)
    return Failure("http_status", "Receiver returned a terminal HTTP status", False)


def network_failure(exc: Exception) -> Failure:
    if isinstance(exc, TimeoutError | httpx.TimeoutException):
        return Failure("http_timeout", "HTTP delivery timed out", True)
    cause: BaseException | None = exc
    while cause is not None:
        if isinstance(cause, ssl.SSLCertVerificationError):
            return Failure("tls_certificate", "TLS certificate verification failed", False)
        if isinstance(cause, socket.gaierror):
            return Failure(
                "dns_resolution",
                "Destination DNS resolution failed",
                cause.errno
                not in {socket.EAI_NONAME, getattr(socket, "EAI_NODATA", socket.EAI_NONAME)},
            )
        cause = cause.__cause__
    if isinstance(exc, httpx.InvalidURL | httpx.UnsupportedProtocol | httpx.LocalProtocolError):
        return Failure("invalid_destination", "Invalid HTTP destination or request", False)
    return Failure("http_transport", "HTTP transport failed", True)


def retry_after(value: str | None, now: datetime) -> float:
    if value is None:
        return 0
    value = value.strip()
    if value.isascii() and value.isdecimal():
        digits = value.lstrip("0") or "0"
        return float(digits) if len(digits) <= 6 else float("inf")
    try:
        when = parsedate_to_datetime(value)
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        return max(0, (when - now).total_seconds())
    except (ValueError, OverflowError, TypeError):
        return 0


def retry_delay(
    attempt: int,
    initial: int,
    maximum: int,
    minimum: float = 0,
    uniform: Callable[[float, float], float] = random.uniform,
) -> float:
    # Endpoint maximum is at most 86400, so 17 doublings saturate every valid policy.
    cap = min(maximum, initial * 2 ** min(17, max(0, attempt - 1)))
    return max(minimum, uniform(0, cap))


def remaining_budget(budget: int, started: int) -> int:
    return max(0, budget - started)


def replayable(reason: str | None) -> bool:
    return reason in {
        "http_status",
        "attempt_budget_exhausted",
        "http_transport",
        "http_timeout",
        "dns_resolution",
        "lease_expired",
        "dispatch_deadline",
        "signing_key_unavailable",
    }
