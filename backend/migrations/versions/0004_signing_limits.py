"""Add encrypted endpoint signing keys and durable send deferrals."""

import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("delivery_jobs", sa.Column("deferral_reason", sa.String(32)))
    op.add_column(
        "delivery_jobs",
        sa.Column(
            "rate_limit_deferrals",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("0"),
        ),
    )
    op.create_table(
        "endpoint_signing_keys",
        sa.Column("id", sa.Uuid(), server_default=sa.text("gen_random_uuid()"), primary_key=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("endpoint_id", sa.Uuid(), sa.ForeignKey("endpoints.id"), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column("encrypted_secret", sa.LargeBinary(), nullable=False),
        sa.Column(
            "created_by", sa.Uuid(), sa.ForeignKey("producer_credentials.id"), nullable=False
        ),
        sa.Column("activated_by", sa.Uuid(), sa.ForeignKey("producer_credentials.id")),
        sa.Column("revoked_by", sa.Uuid(), sa.ForeignKey("producer_credentials.id")),
        sa.Column("is_current", sa.Boolean(), nullable=False, server_default=sa.text("false")),
        sa.Column("activated_at", sa.DateTime(timezone=True)),
        sa.Column("accept_until", sa.DateTime(timezone=True)),
        sa.Column("revoked_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint("endpoint_id", "version", name="uq_signing_endpoint_version"),
    )
    op.create_index(
        "uq_signing_current",
        "endpoint_signing_keys",
        ["endpoint_id"],
        unique=True,
        postgresql_where=sa.text("is_current"),
    )


def downgrade() -> None:
    raise NotImplementedError("Downgrade would discard signing key history")
