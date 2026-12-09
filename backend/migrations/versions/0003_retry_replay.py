"""Persist retry policy snapshots, dead-letter metadata and replay audit rows."""

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    for name, default in (
        ("retry_budget", "5"),
        ("retry_initial", "2"),
        ("retry_maximum", "300"),
        ("replay_generation", "0"),
        ("generation_attempt_count", "0"),
    ):
        op.add_column(
            "delivery_jobs",
            sa.Column(name, sa.Integer(), nullable=False, server_default=sa.text(default)),
        )
    op.add_column("delivery_jobs", sa.Column("dead_letter_at", sa.DateTime(timezone=True)))
    op.add_column("delivery_jobs", sa.Column("last_http_status", sa.Integer()))
    op.add_column("delivery_jobs", sa.Column("last_attempt_id", sa.Uuid()))
    op.add_column(
        "delivery_jobs",
        sa.Column("replay_eligible", sa.Boolean(), nullable=False, server_default=sa.text("false")),
    )
    op.add_column(
        "delivery_attempts",
        sa.Column("replay_generation", sa.Integer(), nullable=False, server_default=sa.text("0")),
    )
    op.add_column("delivery_attempts", sa.Column("retry_at", sa.DateTime(timezone=True)))
    op.add_column("delivery_attempts", sa.Column("failure_classification", sa.String(16)))
    op.execute("""
        UPDATE delivery_jobs AS j SET retry_budget = e.max_attempts,
            retry_initial = e.initial_retry_delay_seconds,
            retry_maximum = e.max_retry_delay_seconds,
            generation_attempt_count = j.attempt_count
        FROM endpoints AS e WHERE e.id = j.endpoint_id
    """)
    op.execute("""
        UPDATE delivery_jobs SET dead_letter_at = updated_at,
            replay_eligible = coalesce(last_error IN ('http_status','attempt_budget_exhausted',
                'http_transport','http_timeout','dispatch_deadline'), false)
        WHERE status = 'DEAD_LETTER'
    """)
    op.execute("""
        UPDATE delivery_jobs AS j SET last_attempt_id = a.id, last_http_status = a.http_status_code
        FROM delivery_attempts AS a WHERE a.delivery_id = j.id
            AND a.attempt_number = j.attempt_count AND j.status = 'DEAD_LETTER'
    """)
    op.create_table(
        "delivery_replays",
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), primary_key=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("delivery_id", sa.Uuid(), sa.ForeignKey("delivery_jobs.id"), nullable=False),
        sa.Column("replay_generation", sa.Integer(), nullable=False),
        sa.Column(
            "requested_by", sa.Uuid(), sa.ForeignKey("producer_credentials.id"), nullable=False
        ),
        sa.Column("idempotency_key", sa.String(128), nullable=False),
        sa.Column("request_fingerprint", sa.String(64), nullable=False),
        sa.Column("previous_failure_reason", sa.String(1000), nullable=False),
        sa.Column("previous_attempt_count", sa.Integer(), nullable=False),
        sa.Column("retry_budget", sa.Integer(), nullable=False),
        sa.Column("publication_id", sa.Uuid(), sa.ForeignKey("outbox.id"), nullable=False),
        sa.UniqueConstraint("delivery_id", "replay_generation", name="uq_replay_generation"),
        sa.UniqueConstraint("delivery_id", "idempotency_key", name="uq_replay_key"),
    )


def downgrade() -> None:
    raise NotImplementedError("Downgrading would discard retry and replay audit history")
