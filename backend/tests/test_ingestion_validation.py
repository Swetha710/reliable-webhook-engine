import errno
from types import SimpleNamespace

import pytest
from app.errors import database_unavailable
from app.repositories import matching_endpoints
from app.schemas import EndpointCreate, EventCreate
from app.security import KEY_PATTERN, hash_key, issue_key, verify_key
from app.validation import MAX_PAYLOAD_BYTES, canonical_json, fingerprint, validate_endpoint_url
from pydantic import ValidationError
from sqlalchemy.dialects import postgresql
from sqlalchemy.exc import IntegrityError, OperationalError


def test_fingerprint_canonicalizes_objects_and_preserves_array_order() -> None:
    one = canonical_json({"b": [{"z": 1, "a": 2}, 3], "a": "₹"})
    two = canonical_json({"a": "₹", "b": [{"a": 2, "z": 1}, 3]})
    assert one == two == '{"a":"₹","b":[{"a":2,"z":1},3]}'.encode()
    digest = fingerprint("payment.succeeded", one)
    assert digest == fingerprint("payment.succeeded", two)
    assert digest != fingerprint("payment.failed", one)
    assert digest != fingerprint("payment.succeeded", canonical_json({"b": [3], "a": "₹"}))
    assert canonical_json({"n": 1}) != canonical_json({"n": 1.0})


@pytest.mark.parametrize("event_type", ["", "a.*", "a..b", ".a", "a\n", "a" * 129])
def test_invalid_event_types(event_type: str) -> None:
    with pytest.raises(ValidationError):
        EventCreate(event_type=event_type, data={})


def test_payload_size_in_utf8() -> None:
    accepted = {"x": "é" * ((MAX_PAYLOAD_BYTES - 8) // 2)}
    assert len(canonical_json(accepted)) == MAX_PAYLOAD_BYTES
    with pytest.raises(ValidationError):
        EventCreate(event_type="a", data={"x": accepted["x"] + "é"})


@pytest.mark.parametrize("value", [float("nan"), float("inf"), "\x00", "\ud800"])
def test_jsonb_incompatible_values_rejected(value: object) -> None:
    with pytest.raises(ValidationError):
        EventCreate(event_type="a", data={"value": value})


@pytest.mark.parametrize(
    "option",
    [
        {"rate_limit_per_second": 0},
        {"request_timeout_seconds": float("inf")},
        {"burst_capacity": -1},
        {"burst_capacity": True},
        {"max_attempts": 21},
        {"initial_retry_delay_seconds": 5, "max_retry_delay_seconds": 4},
    ],
)
def test_endpoint_policy_bounds(option: dict) -> None:
    with pytest.raises(ValidationError):
        EndpointCreate(name="shop", url="https://shop.example", **option)


@pytest.mark.parametrize(
    "url",
    [
        "ftp://a.example/path",
        "http://a.example/path",
        "https://u:p@a.example",
        "https://a.example#fragment",
        "https://127.0.0.1",
        "https://169.254.169.254",
        "https://[::ffff:127.0.0.1]",
        "https://[fe80::1%25en0]",
        "https://a.localhost",
        "https://127.1",
        "https://0x7f000001",
        "https://a.example:0/",
        "https://a.example\\foo",
        "https://a.example\t",
        "https://[receiver.example]",
        "https://[2606:4700:4700::1111]suffix",
        "https://a.example:/",
    ],
)
def test_unsafe_endpoint_urls_rejected(url: str) -> None:
    with pytest.raises(ValueError):
        validate_endpoint_url(url, set())


def test_valid_and_explicit_development_endpoint_urls() -> None:
    validate_endpoint_url("https://receiver.example/webhook", set())
    validate_endpoint_url("https://[2606:4700:4700::1111]/webhook", set())
    validate_endpoint_url("http://demo:8000/webhook", {"demo"})
    with pytest.raises(ValueError):
        validate_endpoint_url("http://other:8000/webhook", {"demo"})


def test_api_key_hash_and_identifier() -> None:
    key_id, api_key = issue_key()
    parsed = KEY_PATTERN.fullmatch(api_key)
    assert parsed and parsed[1] == key_id
    digest = hash_key(api_key)
    assert len(digest) == 64 and api_key not in digest
    assert verify_key(api_key, digest)
    assert not verify_key(issue_key()[1], digest)


def test_database_errors_are_classified_by_connection_and_sqlstate() -> None:
    assert database_unavailable(ConnectionRefusedError(errno.ECONNREFUSED, "refused"))
    assert database_unavailable(OperationalError(None, None, SimpleNamespace(sqlstate="57P01")))
    assert not database_unavailable(IntegrityError(None, None, SimpleNamespace(sqlstate="23514")))


def test_subscription_query_uses_exact_and_active_match() -> None:
    from uuid import uuid4

    producer_id = uuid4()
    query = matching_endpoints(producer_id, "payment.succeeded").compile(
        dialect=postgresql.dialect()
    )
    assert "subscriptions.event_type =" in str(query)
    assert "endpoints.is_active IS true" in str(query)
    assert "subscriptions.is_active IS true" in str(query)
    assert set(query.params.values()) == {producer_id, "payment.succeeded"}
