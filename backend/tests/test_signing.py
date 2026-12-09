import hmac
from uuid import UUID

import pytest
from app.delivery.limits import Bucket
from app.signing import VerificationKey, new_secret, signature, signed_headers, vault, verify
from cryptography.fernet import Fernet, InvalidToken
from pydantic import SecretStr
from starlette.datastructures import Headers

IDS = tuple(UUID(int=i) for i in range(1, 7))
BODY = b'{"id":"00000000-0000-0000-0000-000000000001","data":{"a":1}}'
NOW = 1800000000


def test_encryption_is_authenticated_and_bound_to_endpoint_and_key():
    secret = new_secret()
    assert len(secret) == 32 and secret != new_secret()
    master = SecretStr(Fernet.generate_key().decode())
    ciphertext = vault(master, IDS[3], IDS[5], secret)
    assert secret not in ciphertext
    assert vault(master, IDS[3], IDS[5], ciphertext, decrypt=True) == secret
    with pytest.raises(ValueError):
        vault(master, IDS[3], IDS[4], ciphertext, decrypt=True)
    with pytest.raises(InvalidToken):
        vault(SecretStr(Fernet.generate_key().decode()), IDS[3], IDS[5], ciphertext, decrypt=True)


def test_signature_vector_and_constant_time_verification(monkeypatch):
    secret = bytes(range(32))
    expected = (
        "v1="
        + hmac.digest(
            secret,
            f"v1\n{NOW}\n".encode() + b"".join(f"{value}\n".encode() for value in IDS) + BODY,
            "sha256",
        ).hex()
    )
    assert expected == "v1=d8798d49c1e40e3950fb6d0d6f0838d19d80e0616cb2b93f624447f1b235939b"
    assert signature(secret, str(NOW), IDS, BODY) == expected
    headers = Headers(signed_headers(secret, IDS, BODY, NOW))
    key = VerificationKey(secret, IDS[4], IDS[5])
    real = hmac.compare_digest
    comparisons = []

    def observed(a, b):
        comparisons.append((a, b))
        return real(a, b)

    monkeypatch.setattr(hmac, "compare_digest", observed)
    assert verify(headers, BODY, key, NOW, 300) == IDS[0]
    assert comparisons == [(expected, expected)]


@pytest.mark.parametrize(
    ("header", "value"),
    [
        ("X-Webhook-Signature", "v1=0000"),
        ("X-Webhook-Signature", "v1=" + "0" * 64),
        ("X-Webhook-Timestamp", "1800000001"),
        ("X-Webhook-Timestamp", "-1800000000"),
        ("X-Webhook-Delivery-Id", str(UUID(int=10))),
        ("X-Webhook-Producer-Id", str(UUID(int=11))),
    ],
)
def test_invalid_signature_metadata(header, value):
    secret = bytes(range(32))
    headers = signed_headers(secret, IDS, BODY, NOW) | {header: value}
    with pytest.raises(ValueError):
        verify(Headers(headers), BODY, VerificationKey(secret, IDS[4], IDS[5]), NOW, 300)


def test_raw_body_authentication_timestamp_and_payload_identity():
    secret = bytes(range(32))
    headers = Headers(signed_headers(secret, IDS, BODY, NOW))
    key = VerificationKey(secret, IDS[4], IDS[5])
    assert verify(headers, BODY, key, NOW + 300, 300) == IDS[0]
    for current in (NOW - 301, NOW + 301):
        with pytest.raises(ValueError):
            verify(headers, BODY, key, current, 300)
    with pytest.raises(ValueError):
        verify(headers, BODY + b" ", key, NOW, 300)
    wrong_body = b'{"id":"00000000-0000-0000-0000-000000000010"}'
    with pytest.raises(ValueError):
        verify(Headers(signed_headers(secret, IDS, wrong_body, NOW)), wrong_body, key, NOW, 300)


@pytest.mark.parametrize(
    ("rate", "capacity"),
    [
        (0, 1),
        (float("inf"), 1),
        (0.0001, 1),
        (1, 0),
        (1, 10001),
    ],
)
def test_limit_configuration(rate, capacity):
    with pytest.raises(ValueError):
        Bucket("bucket", rate, capacity)
