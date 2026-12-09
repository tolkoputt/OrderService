"""create inbox table

Revision ID: 9c4a0f1b7d2e
Revises: 64aebd353fd1
Create Date: 2026-12-10 04:04:42.678000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "9c4a0f1b7d2e"
down_revision: str | Sequence[str] | None = "64aebd353fd1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "inbox",
        sa.Column("id", sa.Uuid(), nullable=False),
        sa.Column("topic", sa.String(), nullable=False),
        sa.Column("partition", sa.Integer(), nullable=False),
        sa.Column("offset", sa.BigInteger(), nullable=False),
        sa.Column("payload", sa.JSON(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("processing_error", sa.Text(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "topic",
            "partition",
            "offset",
            name="uq_inbox_kafka_offset",
        ),
    )
    op.create_index(
        "ix_inbox_status_topic_partition_offset",
        "inbox",
        ["status", "topic", "partition", "offset"],
    )


def downgrade() -> None:
    op.drop_index("ix_inbox_status_topic_partition_offset", table_name="inbox")
    op.drop_table("inbox")
