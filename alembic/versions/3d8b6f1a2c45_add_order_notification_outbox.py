"""add order notification outbox

Revision ID: 3d8b6f1a2c45
Revises: 9c4a0f1b7d2e
Create Date: 2026-12-10 04:43:40.314000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "3d8b6f1a2c45"
down_revision: str | Sequence[str] | None = "9c4a0f1b7d2e"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "order_notifications",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("order_id", sa.Uuid(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("message", sa.Text(), nullable=False),
        sa.Column("idempotency_key", sa.String(), nullable=False),
        sa.Column("delivery_status", sa.String(), nullable=False),
        sa.Column("attempt_count", sa.Integer(), nullable=False),
        sa.Column("last_error", sa.Text(), nullable=True),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "idempotency_key",
            name="uq_order_notifications_idempotency_key",
        ),
    )
    op.create_index(
        "ix_order_notifications_status_created_at",
        "order_notifications",
        ["delivery_status", "created_at"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_order_notifications_status_created_at",
        table_name="order_notifications",
    )
    op.drop_table("order_notifications")
