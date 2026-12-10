"""make order idempotency keys unique and non-null

Revision ID: a6c91e7b204f
Revises: 3d8b6f1a2c45
Create Date: 2026-12-10 05:40:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa

from alembic import op

revision: str = "a6c91e7b204f"
down_revision: str | Sequence[str] | None = "3d8b6f1a2c45"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        sa.text(
            """
            WITH ranked_orders AS (
                SELECT
                    id,
                    idemp_key,
                    row_number() OVER (
                        PARTITION BY idemp_key
                        ORDER BY created_at, id
                    ) AS duplicate_number
                FROM orders
            )
            UPDATE orders
            SET idemp_key = 'legacy-order:' || orders.id::text
            FROM ranked_orders
            WHERE orders.id = ranked_orders.id
              AND (
                  ranked_orders.idemp_key IS NULL
                  OR ranked_orders.duplicate_number > 1
              )
            """
        )
    )
    op.alter_column("orders", "idemp_key", nullable=False)
    op.create_unique_constraint("uq_orders_idemp_key", "orders", ["idemp_key"])


def downgrade() -> None:
    op.drop_constraint("uq_orders_idemp_key", "orders", type_="unique")
    op.alter_column("orders", "idemp_key", nullable=True)
