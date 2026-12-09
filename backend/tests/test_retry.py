import socket
import ssl
from datetime import UTC, datetime

import httpx
import pytest
from app.delivery.retry import (
    HORIZON,
    http_failure,
    network_failure,
    remaining_budget,
    replayable,
    retry_after,
    retry_delay,
)

NOW = datetime(2026, 12, 9, 12, tzinfo=UTC)


@pytest.mark.parametrize(
    ("status", "retryable"),
    [
        (200, None),
        (204, None),
        (301, False),
        (400, False),
        (408, True),
        (429, True),
        (500, True),
        (503, True),
        (599, True),
        (600, False),
    ],
)
def test_status_policy(status, retryable):
    result = http_failure(status)
    assert (result.retryable if result else None) is retryable


@pytest.mark.parametrize(
    ("cause", "code", "retryable"),
    [
        (socket.gaierror(socket.EAI_AGAIN, "temporary"), "dns_resolution", True),
        (socket.gaierror(socket.EAI_NONAME, "unknown"), "dns_resolution", False),
        (ssl.SSLCertVerificationError(), "tls_certificate", False),
        (ConnectionRefusedError(), "http_transport", True),
    ],
)
def test_network_cause(cause, code, retryable):
    error = httpx.ConnectError("private exception")
    error.__cause__ = cause
    result = network_failure(error)
    assert (result.code, result.retryable) == (code, retryable)
    assert "private" not in result.message


@pytest.mark.parametrize("error", [httpx.ConnectTimeout, httpx.ReadTimeout, httpx.WriteTimeout])
def test_network_timeout(error):
    assert network_failure(error("private")).code == "http_timeout"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (None, 0),
        ("-1", 0),
        ("bad", 0),
        ("4", 4),
        ("Wed, 09 Dec 2026 12:00:05 GMT", 5),
        ("Wed, 09 Dec 2026 13:00:05 +0100", 5),
        ("Wed, 09 Dec 2026 11:59:00 GMT", 0),
        ("99999999999999999999999999", float("inf")),
        ("86401", HORIZON + 1),
    ],
)
def test_retry_after_formats(value, expected):
    assert retry_after(value, NOW) == expected


def test_full_jitter_cap_and_receiver_floor():
    assert retry_delay(1, 2, 300, uniform=lambda low, high: high) == 2
    assert retry_delay(3, 2, 300, uniform=lambda low, high: high / 2) == 4
    assert retry_delay(10**9, 2, 300, uniform=lambda low, high: high) == 300
    assert retry_delay(1, 2, 300, 900, uniform=lambda low, high: low) == 900


def test_budget_and_replay_rules():
    assert remaining_budget(5, 2) == 3
    assert remaining_budget(5, 7) == 0
    assert replayable("http_status")
    assert not replayable("destination_changed")
    assert not replayable("retry_after_horizon")
