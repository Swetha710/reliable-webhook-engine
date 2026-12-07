"""Durable event ingestion schema

Revision ID: 0001
Revises:
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "producers",
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("description", sa.String(length=1000), nullable=True),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_table(
        "endpoints",
        sa.Column("producer_id", sa.Uuid(), nullable=False),
        sa.Column("name", sa.String(length=120), nullable=False),
        sa.Column("description", sa.String(length=1000), nullable=True),
        sa.Column("url", sa.String(length=2048), nullable=False),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("signing_secret_reference", sa.String(length=255), nullable=True),
        sa.Column(
            "rate_limit_per_second", sa.Float(), server_default=sa.text("10"), nullable=False
        ),
        sa.Column("burst_capacity", sa.Integer(), server_default=sa.text("10"), nullable=False),
        sa.Column(
            "request_timeout_seconds", sa.Float(), server_default=sa.text("10"), nullable=False
        ),
        sa.Column("max_attempts", sa.Integer(), server_default=sa.text("5"), nullable=False),
        sa.Column(
            "initial_retry_delay_seconds", sa.Integer(), server_default=sa.text("2"), nullable=False
        ),
        sa.Column(
            "max_retry_delay_seconds", sa.Integer(), server_default=sa.text("300"), nullable=False
        ),
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("burst_capacity BETWEEN 1 AND 10000", name="ck_endpoints_burst"),
        sa.CheckConstraint(
            "initial_retry_delay_seconds > 0 AND "
            "initial_retry_delay_seconds <= max_retry_delay_seconds AND "
            "max_retry_delay_seconds <= 86400",
            name="ck_endpoints_retry_delays",
        ),
        sa.CheckConstraint("max_attempts BETWEEN 1 AND 20", name="ck_endpoints_attempts"),
        sa.CheckConstraint(
            "rate_limit_per_second > 0 AND rate_limit_per_second <= 10000", name="ck_endpoints_rate"
        ),
        sa.CheckConstraint(
            "request_timeout_seconds > 0 AND request_timeout_seconds <= 120",
            name="ck_endpoints_timeout",
        ),
        sa.ForeignKeyConstraint(
            ["producer_id"],
            ["producers.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("producer_id", "id", name="uq_endpoints_producer_id"),
    )
    op.create_index(
        "ix_endpoints_producer_created",
        "endpoints",
        ["producer_id", "created_at", "id"],
        unique=False,
    )
    op.create_table(
        "events",
        sa.Column("producer_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("idempotency_key", sa.String(length=128), nullable=False),
        sa.Column("payload_hash", sa.String(length=64), nullable=False),
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("jsonb_typeof(payload) = 'object'", name="ck_events_payload_object"),
        sa.CheckConstraint("length(payload_hash) = 64", name="ck_events_hash_length"),
        sa.ForeignKeyConstraint(
            ["producer_id"],
            ["producers.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("producer_id", "id", name="uq_events_producer_id"),
        sa.UniqueConstraint("producer_id", "idempotency_key", name="uq_events_producer_key"),
    )
    op.create_index(
        "ix_events_producer_created", "events", ["producer_id", "created_at", "id"], unique=False
    )
    op.create_index(
        "ix_events_producer_type_created",
        "events",
        ["producer_id", "event_type", "created_at", "id"],
        unique=False,
    )
    op.create_table(
        "producer_credentials",
        sa.Column("producer_id", sa.Uuid(), nullable=False),
        sa.Column("key_identifier", sa.String(length=32), nullable=False),
        sa.Column("key_hash", sa.String(length=64), nullable=False),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("length(key_hash) = 64", name="ck_credentials_hash_length"),
        sa.CheckConstraint("revoked_at IS NULL OR NOT is_active", name="ck_credentials_revoked"),
        sa.ForeignKeyConstraint(
            ["producer_id"],
            ["producers.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("key_identifier", name="uq_credentials_key_identifier"),
    )
    op.create_index(
        "ix_credentials_producer", "producer_credentials", ["producer_id"], unique=False
    )
    op.create_table(
        "delivery_jobs",
        sa.Column("producer_id", sa.Uuid(), nullable=False),
        sa.Column("event_id", sa.Uuid(), nullable=False),
        sa.Column("endpoint_id", sa.Uuid(), nullable=False),
        sa.Column(
            "status", sa.String(length=16), server_default=sa.text("'PENDING'"), nullable=False
        ),
        sa.Column("attempt_count", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=True,
        ),
        sa.Column("claimed_by", sa.String(length=128), nullable=True),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("claim_token", sa.Uuid(), nullable=True),
        sa.Column("delivered_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.String(length=1000), nullable=True),
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "status IN ('PENDING', 'PROCESSING', 'RETRY_SCHEDULED', 'DELIVERED', 'DEAD_LETTER')",
            name="ck_deliveries_status",
        ),
        sa.CheckConstraint("attempt_count >= 0", name="ck_deliveries_attempt_count"),
        sa.ForeignKeyConstraint(
            ["producer_id", "endpoint_id"],
            ["endpoints.producer_id", "endpoints.id"],
            name="fk_deliveries_producer_endpoint",
        ),
        sa.ForeignKeyConstraint(
            ["producer_id", "event_id"],
            ["events.producer_id", "events.id"],
            name="fk_deliveries_producer_event",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("event_id", "endpoint_id", name="uq_deliveries_event_endpoint"),
    )
    op.create_index(
        "ix_deliveries_due",
        "delivery_jobs",
        ["next_attempt_at", "id"],
        unique=False,
        postgresql_where=sa.text("status IN ('PENDING', 'RETRY_SCHEDULED')"),
    )
    op.create_index(
        "ix_deliveries_expired_lease",
        "delivery_jobs",
        ["lease_expires_at", "id"],
        unique=False,
        postgresql_where=sa.text("status = 'PROCESSING'"),
    )
    op.create_index(
        "ix_deliveries_producer_created",
        "delivery_jobs",
        ["producer_id", "created_at", "id"],
        unique=False,
    )
    op.create_index(
        "ix_deliveries_producer_endpoint",
        "delivery_jobs",
        ["producer_id", "endpoint_id", "created_at", "id"],
        unique=False,
    )
    op.create_index(
        "ix_deliveries_producer_status",
        "delivery_jobs",
        ["producer_id", "status", "created_at", "id"],
        unique=False,
    )
    op.create_table(
        "subscriptions",
        sa.Column("endpoint_id", sa.Uuid(), nullable=False),
        sa.Column("event_type", sa.String(length=128), nullable=False),
        sa.Column("is_active", sa.Boolean(), server_default=sa.text("true"), nullable=False),
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["endpoint_id"],
            ["endpoints.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("endpoint_id", "event_type", name="uq_subscriptions_endpoint_type"),
    )
    op.create_index(
        "ix_subscriptions_active_type",
        "subscriptions",
        ["event_type", "endpoint_id"],
        unique=False,
        postgresql_where=sa.text("is_active"),
    )
    op.create_table(
        "delivery_attempts",
        sa.Column("delivery_id", sa.Uuid(), nullable=False),
        sa.Column("attempt_number", sa.Integer(), nullable=False),
        sa.Column(
            "started_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("http_status_code", sa.Integer(), nullable=True),
        sa.Column("duration_ms", sa.Integer(), nullable=True),
        sa.Column("outcome", sa.String(length=32), nullable=True),
        sa.Column("error_code", sa.String(length=64), nullable=True),
        sa.Column("sanitized_error_message", sa.String(length=1000), nullable=True),
        sa.Column("retry_decision", sa.String(length=32), nullable=True),
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint("attempt_number > 0", name="ck_attempts_number"),
        sa.CheckConstraint("completed_at >= started_at", name="ck_attempts_completion_time"),
        sa.CheckConstraint("duration_ms >= 0", name="ck_attempts_duration"),
        sa.CheckConstraint("http_status_code BETWEEN 100 AND 599", name="ck_attempts_http_status"),
        sa.ForeignKeyConstraint(
            ["delivery_id"],
            ["delivery_jobs.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("delivery_id", "attempt_number", name="uq_attempts_delivery_number"),
    )
    op.create_table(
        "outbox",
        sa.Column("delivery_id", sa.Uuid(), nullable=False),
        sa.Column("generation", sa.Integer(), server_default=sa.text("0"), nullable=False),
        sa.Column(
            "message_type",
            sa.String(length=64),
            server_default=sa.text("'delivery.requested'"),
            nullable=False,
        ),
        sa.Column(
            "publication_status",
            sa.String(length=16),
            server_default=sa.text("'PENDING'"),
            nullable=False,
        ),
        sa.Column(
            "publication_attempt_count", sa.Integer(), server_default=sa.text("0"), nullable=False
        ),
        sa.Column(
            "next_attempt_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("claimed_by", sa.String(length=128), nullable=True),
        sa.Column("claimed_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("lease_expires_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("claim_token", sa.Uuid(), nullable=True),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("last_error", sa.String(length=1000), nullable=True),
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "publication_status IN ('PENDING', 'PROCESSING', 'PUBLISHED')", name="ck_outbox_status"
        ),
        sa.CheckConstraint("generation >= 0", name="ck_outbox_generation"),
        sa.CheckConstraint("publication_attempt_count >= 0", name="ck_outbox_attempt_count"),
        sa.ForeignKeyConstraint(
            ["delivery_id"],
            ["delivery_jobs.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("delivery_id", "generation", name="uq_outbox_delivery_generation"),
    )
    op.create_index(
        "ix_outbox_due",
        "outbox",
        ["next_attempt_at", "id"],
        unique=False,
        postgresql_where=sa.text("publication_status = 'PENDING'"),
    )
    op.create_index(
        "ix_outbox_expired_lease",
        "outbox",
        ["lease_expires_at", "id"],
        unique=False,
        postgresql_where=sa.text("publication_status = 'PROCESSING'"),
    )


def downgrade() -> None:
    op.drop_table("outbox")
    op.drop_table("delivery_attempts")
    op.drop_table("subscriptions")
    op.drop_table("delivery_jobs")
    op.drop_table("producer_credentials")
    op.drop_table("events")
    op.drop_table("endpoints")
    op.drop_table("producers")
