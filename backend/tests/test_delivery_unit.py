from uuid import uuid4

import pytest
from app.config import valid_demo_url
from app.delivery.config import DeliverySettings
from app.delivery.streams import Reference
from pydantic import ValidationError

DATABASE = "postgresql+asyncpg://demo@localhost/demo"
REDIS = "redis://localhost:6379/0"


@pytest.mark.parametrize(
    "url",
    [
        "https://127.0.0.1:9081/webhook",
        "http://localhost:9081/webhook",
        "http://127.0.0.1:80/webhook",
        "http://127.0.0.1:65536/webhook",
        "http://127.0.0.1:9081/webhook?redirect=x",
        "http://127.0.0.1:9081/webhook#x",
        "http://127.0.0.1:9081/../webhook",
        "http://127.0.0.1:9081/%77ebhook",
        "http://127.0.0.1:9081@receiver.example/webhook",
        "http://127.0.0.2:9081/webhook",
    ],
)
def test_demo_destination_is_an_exact_numeric_loopback_url(url: str) -> None:
    assert not valid_demo_url(url)
    assert valid_demo_url("http://127.0.0.1:9081/webhook")


def test_production_cannot_enable_demo_mode() -> None:
    with pytest.raises(ValidationError):
        DeliverySettings(
            database_url=DATABASE,
            redis_url=REDIS,
            environment="production",
            delivery_demo_mode=True,
            delivery_demo_urls={"http://127.0.0.1:9081/webhook"},
        )


def test_http_deadline_must_fit_inside_claim_with_margin() -> None:
    with pytest.raises(ValidationError):
        DeliverySettings(database_url=DATABASE, redis_url=REDIS, delivery_processing_lease=12)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        (b"schema_version", b"2"),
        (b"delivery_id", b"\xff" * 36),
        (b"publication_generation", b"-1"),
        (b"publication_generation", b"9999999999"),
        (b"correlation_id", b"redacted"),
        (b"unexpected_field", b"value"),
    ],
)
def test_invalid_stream_fields_rejected(key: bytes, value: bytes) -> None:
    reference = Reference(uuid4(), uuid4(), 7)
    assert Reference.parse(reference.fields()) == reference
    with pytest.raises(ValueError):
        Reference.parse(reference.fields() | {key: value})
