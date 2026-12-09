from datetime import datetime
from enum import StrEnum
from uuid import UUID

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class DeliveryStatus(StrEnum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    RETRY_SCHEDULED = "RETRY_SCHEDULED"
    DELIVERED = "DELIVERED"
    DEAD_LETTER = "DEAD_LETTER"


class PublicationStatus(StrEnum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    PUBLISHED = "PUBLISHED"


class Base(DeclarativeBase):
    type_annotation_map = {datetime: DateTime(timezone=True)}


class Record:
    id: Mapped[UUID] = mapped_column(primary_key=True, server_default=text("gen_random_uuid()"))
    created_at: Mapped[datetime] = mapped_column(server_default=func.now())


class Updated:
    updated_at: Mapped[datetime] = mapped_column(server_default=func.now(), onupdate=func.now())


class Producer(Record, Updated, Base):
    __tablename__ = "producers"

    name: Mapped[str] = mapped_column(String(120))
    description: Mapped[str | None] = mapped_column(String(1000))
    is_active: Mapped[bool] = mapped_column(Boolean, server_default=text("true"))


class Credential(Record, Base):
    __tablename__ = "producer_credentials"
    __table_args__ = (
        UniqueConstraint("key_identifier", name="uq_credentials_key_identifier"),
        CheckConstraint("length(key_hash) = 64", name="ck_credentials_hash_length"),
        CheckConstraint("revoked_at IS NULL OR NOT is_active", name="ck_credentials_revoked"),
        Index("ix_credentials_producer", "producer_id"),
    )

    producer_id: Mapped[UUID] = mapped_column(ForeignKey("producers.id"))
    key_identifier: Mapped[str] = mapped_column(String(32))
    key_hash: Mapped[str] = mapped_column(String(64))
    is_active: Mapped[bool] = mapped_column(Boolean, server_default=text("true"))
    expires_at: Mapped[datetime | None]
    revoked_at: Mapped[datetime | None]


class Endpoint(Record, Updated, Base):
    __tablename__ = "endpoints"
    __table_args__ = (
        UniqueConstraint("producer_id", "id", name="uq_endpoints_producer_id"),
        CheckConstraint(
            "rate_limit_per_second > 0 AND rate_limit_per_second <= 10000",
            name="ck_endpoints_rate",
        ),
        CheckConstraint("burst_capacity BETWEEN 1 AND 10000", name="ck_endpoints_burst"),
        CheckConstraint(
            "request_timeout_seconds > 0 AND request_timeout_seconds <= 120",
            name="ck_endpoints_timeout",
        ),
        CheckConstraint("max_attempts BETWEEN 1 AND 20", name="ck_endpoints_attempts"),
        CheckConstraint(
            "initial_retry_delay_seconds > 0 AND "
            "initial_retry_delay_seconds <= max_retry_delay_seconds "
            "AND max_retry_delay_seconds <= 86400",
            name="ck_endpoints_retry_delays",
        ),
        Index("ix_endpoints_producer_created", "producer_id", "created_at", "id"),
    )

    producer_id: Mapped[UUID] = mapped_column(ForeignKey("producers.id"))
    name: Mapped[str] = mapped_column(String(120))
    description: Mapped[str | None] = mapped_column(String(1000))
    url: Mapped[str] = mapped_column(String(2048))
    is_active: Mapped[bool] = mapped_column(Boolean, server_default=text("true"))
    signing_secret_reference: Mapped[str | None] = mapped_column(String(255))
    rate_limit_per_second: Mapped[float] = mapped_column(Float, server_default=text("10"))
    burst_capacity: Mapped[int] = mapped_column(Integer, server_default=text("10"))
    request_timeout_seconds: Mapped[float] = mapped_column(Float, server_default=text("10"))
    max_attempts: Mapped[int] = mapped_column(Integer, server_default=text("5"))
    initial_retry_delay_seconds: Mapped[int] = mapped_column(Integer, server_default=text("2"))
    max_retry_delay_seconds: Mapped[int] = mapped_column(Integer, server_default=text("300"))


class Subscription(Record, Base):
    __tablename__ = "subscriptions"
    __table_args__ = (
        UniqueConstraint("endpoint_id", "event_type", name="uq_subscriptions_endpoint_type"),
        Index(
            "ix_subscriptions_active_type",
            "event_type",
            "endpoint_id",
            postgresql_where=text("is_active"),
        ),
    )

    endpoint_id: Mapped[UUID] = mapped_column(ForeignKey("endpoints.id"))
    event_type: Mapped[str] = mapped_column(String(128))
    is_active: Mapped[bool] = mapped_column(Boolean, server_default=text("true"))


class Event(Record, Base):
    __tablename__ = "events"
    __table_args__ = (
        UniqueConstraint("producer_id", "idempotency_key", name="uq_events_producer_key"),
        UniqueConstraint("producer_id", "id", name="uq_events_producer_id"),
        CheckConstraint("jsonb_typeof(payload) = 'object'", name="ck_events_payload_object"),
        CheckConstraint("length(payload_hash) = 64", name="ck_events_hash_length"),
        Index("ix_events_producer_created", "producer_id", "created_at", "id"),
        Index("ix_events_producer_type_created", "producer_id", "event_type", "created_at", "id"),
    )

    producer_id: Mapped[UUID] = mapped_column(ForeignKey("producers.id"))
    event_type: Mapped[str] = mapped_column(String(128))
    payload: Mapped[dict] = mapped_column(JSONB)
    idempotency_key: Mapped[str] = mapped_column(String(128))
    payload_hash: Mapped[str] = mapped_column(String(64))


class Delivery(Record, Updated, Base):
    __tablename__ = "delivery_jobs"
    __table_args__ = (
        ForeignKeyConstraint(
            ["producer_id", "event_id"],
            ["events.producer_id", "events.id"],
            name="fk_deliveries_producer_event",
        ),
        ForeignKeyConstraint(
            ["producer_id", "endpoint_id"],
            ["endpoints.producer_id", "endpoints.id"],
            name="fk_deliveries_producer_endpoint",
        ),
        UniqueConstraint("event_id", "endpoint_id", name="uq_deliveries_event_endpoint"),
        CheckConstraint(
            "status IN ('PENDING', 'PROCESSING', 'RETRY_SCHEDULED', 'DELIVERED', 'DEAD_LETTER')",
            name="ck_deliveries_status",
        ),
        CheckConstraint("attempt_count >= 0", name="ck_deliveries_attempt_count"),
        Index(
            "ix_deliveries_recovery",
            "next_recovery_at",
            "id",
            postgresql_where=text("status IN ('PENDING', 'PROCESSING')"),
        ),
        Index("ix_deliveries_producer_created", "producer_id", "created_at", "id"),
        Index("ix_deliveries_producer_status", "producer_id", "status", "created_at", "id"),
        Index("ix_deliveries_producer_endpoint", "producer_id", "endpoint_id", "created_at", "id"),
        Index(
            "ix_deliveries_due",
            "next_attempt_at",
            "id",
            postgresql_where=text("status IN ('PENDING', 'RETRY_SCHEDULED')"),
        ),
        Index(
            "ix_deliveries_expired_lease",
            "lease_expires_at",
            "id",
            postgresql_where=text("status = 'PROCESSING'"),
        ),
    )

    producer_id: Mapped[UUID]
    event_id: Mapped[UUID]
    endpoint_id: Mapped[UUID]
    retry_budget: Mapped[int] = mapped_column(server_default=text("5"))
    retry_initial: Mapped[int] = mapped_column(server_default=text("2"))
    retry_maximum: Mapped[int] = mapped_column(server_default=text("300"))
    replay_generation: Mapped[int] = mapped_column(server_default=text("0"))
    generation_attempt_count: Mapped[int] = mapped_column(server_default=text("0"))
    deferral_reason: Mapped[str | None] = mapped_column(String(32))
    rate_limit_deferrals: Mapped[int] = mapped_column(server_default=text("0"))
    dead_letter_at: Mapped[datetime | None]
    last_http_status: Mapped[int | None]
    last_attempt_id: Mapped[UUID | None]
    replay_eligible: Mapped[bool] = mapped_column(server_default=text("false"))
    destination_url: Mapped[str | None] = mapped_column(String(2048))
    next_recovery_at: Mapped[datetime] = mapped_column(server_default=func.now())
    status: Mapped[str] = mapped_column(String(16), server_default=text("'PENDING'"))
    attempt_count: Mapped[int] = mapped_column(server_default=text("0"))
    next_attempt_at: Mapped[datetime | None] = mapped_column(server_default=func.now())
    claimed_by: Mapped[str | None] = mapped_column(String(128))
    claimed_at: Mapped[datetime | None]
    lease_expires_at: Mapped[datetime | None]
    claim_token: Mapped[UUID | None]
    delivered_at: Mapped[datetime | None]
    last_error: Mapped[str | None] = mapped_column(String(1000))


class Attempt(Record, Base):
    __tablename__ = "delivery_attempts"
    __table_args__ = (
        UniqueConstraint("delivery_id", "attempt_number", name="uq_attempts_delivery_number"),
        CheckConstraint("attempt_number > 0", name="ck_attempts_number"),
        CheckConstraint("completed_at >= started_at", name="ck_attempts_completion_time"),
        CheckConstraint("http_status_code BETWEEN 100 AND 599", name="ck_attempts_http_status"),
        CheckConstraint("duration_ms >= 0", name="ck_attempts_duration"),
    )

    delivery_id: Mapped[UUID] = mapped_column(ForeignKey("delivery_jobs.id"))
    replay_generation: Mapped[int] = mapped_column(server_default=text("0"))
    retry_at: Mapped[datetime | None]
    failure_classification: Mapped[str | None] = mapped_column(String(16))
    attempt_number: Mapped[int]
    claim_token: Mapped[UUID | None]
    started_at: Mapped[datetime] = mapped_column(server_default=func.now())
    completed_at: Mapped[datetime | None]
    http_status_code: Mapped[int | None]
    duration_ms: Mapped[int | None]
    outcome: Mapped[str | None] = mapped_column(String(32))
    error_code: Mapped[str | None] = mapped_column(String(64))
    sanitized_error_message: Mapped[str | None] = mapped_column(String(1000))
    retry_decision: Mapped[str | None] = mapped_column(String(32))


class Outbox(Record, Updated, Base):
    __tablename__ = "outbox"
    __table_args__ = (
        UniqueConstraint("delivery_id", "generation", name="uq_outbox_delivery_generation"),
        CheckConstraint("generation >= 0", name="ck_outbox_generation"),
        CheckConstraint(
            "publication_status IN ('PENDING', 'PROCESSING', 'PUBLISHED')",
            name="ck_outbox_status",
        ),
        CheckConstraint("publication_attempt_count >= 0", name="ck_outbox_attempt_count"),
        Index(
            "ix_outbox_due",
            "next_attempt_at",
            "id",
            postgresql_where=text("publication_status = 'PENDING'"),
        ),
        Index(
            "ix_outbox_expired_lease",
            "lease_expires_at",
            "id",
            postgresql_where=text("publication_status = 'PROCESSING'"),
        ),
    )

    delivery_id: Mapped[UUID] = mapped_column(ForeignKey("delivery_jobs.id"))
    generation: Mapped[int] = mapped_column(server_default=text("0"))
    message_type: Mapped[str] = mapped_column(
        String(64), server_default=text("'delivery.requested'")
    )
    publication_status: Mapped[str] = mapped_column(String(16), server_default=text("'PENDING'"))
    publication_attempt_count: Mapped[int] = mapped_column(server_default=text("0"))
    next_attempt_at: Mapped[datetime] = mapped_column(server_default=func.now())
    claimed_by: Mapped[str | None] = mapped_column(String(128))
    claimed_at: Mapped[datetime | None]
    lease_expires_at: Mapped[datetime | None]
    claim_token: Mapped[UUID | None]
    published_at: Mapped[datetime | None]
    stream_entry_id: Mapped[str | None] = mapped_column(String(64))
    last_error: Mapped[str | None] = mapped_column(String(1000))


class Replay(Record, Base):
    __tablename__ = "delivery_replays"
    __table_args__ = (
        UniqueConstraint("delivery_id", "replay_generation", name="uq_replay_generation"),
        UniqueConstraint("delivery_id", "idempotency_key", name="uq_replay_key"),
    )

    delivery_id: Mapped[UUID] = mapped_column(ForeignKey("delivery_jobs.id"))
    replay_generation: Mapped[int]
    requested_by: Mapped[UUID] = mapped_column(ForeignKey("producer_credentials.id"))
    idempotency_key: Mapped[str] = mapped_column(String(128))
    request_fingerprint: Mapped[str] = mapped_column(String(64))
    previous_failure_reason: Mapped[str] = mapped_column(String(1000))
    previous_attempt_count: Mapped[int]
    retry_budget: Mapped[int]
    publication_id: Mapped[UUID] = mapped_column(ForeignKey("outbox.id"))


class SigningKey(Record, Base):
    __tablename__ = "endpoint_signing_keys"
    __table_args__ = (
        UniqueConstraint("endpoint_id", "version", name="uq_signing_endpoint_version"),
        Index(
            "uq_signing_current", "endpoint_id", unique=True, postgresql_where=text("is_current")
        ),
    )

    endpoint_id: Mapped[UUID] = mapped_column(ForeignKey("endpoints.id"))
    version: Mapped[int]
    encrypted_secret: Mapped[bytes]
    created_by: Mapped[UUID] = mapped_column(ForeignKey("producer_credentials.id"))
    activated_by: Mapped[UUID | None] = mapped_column(ForeignKey("producer_credentials.id"))
    revoked_by: Mapped[UUID | None] = mapped_column(ForeignKey("producer_credentials.id"))
    is_current: Mapped[bool] = mapped_column(server_default=text("false"))
    activated_at: Mapped[datetime | None]
    accept_until: Mapped[datetime | None]
    revoked_at: Mapped[datetime | None]
