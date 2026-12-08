"""Persist dispatch destination snapshots and publication/attempt ownership metadata."""

import sqlalchemy as sa
from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Existing jobs have no trusted historical URL. Leave them NULL instead of
    # copying a potentially edited destination into an old queued delivery.
    op.add_column("delivery_jobs", sa.Column("destination_url", sa.String(2048)))
    op.add_column(
        "delivery_jobs",
        sa.Column(
            "next_recovery_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
    )
    op.create_index(
        "ix_deliveries_recovery",
        "delivery_jobs",
        ["next_recovery_at", "id"],
        postgresql_where=sa.text("status IN ('PENDING', 'PROCESSING')"),
    )
    op.add_column("delivery_attempts", sa.Column("claim_token", sa.Uuid()))
    op.add_column("outbox", sa.Column("stream_entry_id", sa.String(64)))


def downgrade() -> None:
    op.drop_column("outbox", "stream_entry_id")
    op.drop_column("delivery_attempts", "claim_token")
    op.drop_index("ix_deliveries_recovery", table_name="delivery_jobs")
    op.drop_column("delivery_jobs", "next_recovery_at")
    op.drop_column("delivery_jobs", "destination_url")
