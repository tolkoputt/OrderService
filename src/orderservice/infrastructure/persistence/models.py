from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import (
    JSON,
    BigInteger,
    DateTime,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    Uuid,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    pass


class OrderModel(Base):
    __tablename__ = "orders"
    __table_args__ = (UniqueConstraint("idemp_key", name="uq_orders_idemp_key"),)

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    idemp_key: Mapped[str] = mapped_column(String(), nullable=False)
    user_id: Mapped[str] = mapped_column(String())
    quantity: Mapped[int] = mapped_column(Integer)
    item_id: Mapped[UUID] = mapped_column(Uuid)
    status: Mapped[str] = mapped_column(String())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class OutBoxModel(Base):
    __tablename__ = "outbox"

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON)
    status: Mapped[str] = mapped_column(String())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))


class InboxModel(Base):
    __tablename__ = "inbox"
    __table_args__ = (
        UniqueConstraint("topic", "partition", "offset", name="uq_inbox_kafka_offset"),
        Index(
            "ix_inbox_status_topic_partition_offset",
            "status",
            "topic",
            "partition",
            "offset",
        ),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    topic: Mapped[str] = mapped_column(String())
    partition: Mapped[int] = mapped_column(Integer)
    offset: Mapped[int] = mapped_column(BigInteger)
    payload: Mapped[dict[str, Any]] = mapped_column(JSON)
    status: Mapped[str] = mapped_column(String())
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    processing_error: Mapped[str | None] = mapped_column(Text, nullable=True)


class OrderNotificationModel(Base):
    __tablename__ = "order_notifications"
    __table_args__ = (
        UniqueConstraint(
            "idempotency_key",
            name="uq_order_notifications_idempotency_key",
        ),
        Index(
            "ix_order_notifications_status_created_at",
            "delivery_status",
            "created_at",
        ),
    )

    id: Mapped[UUID] = mapped_column(Uuid, primary_key=True)
    order_id: Mapped[UUID] = mapped_column(Uuid)
    status: Mapped[str] = mapped_column(String())
    message: Mapped[str] = mapped_column(Text)
    idempotency_key: Mapped[str] = mapped_column(String())
    delivery_status: Mapped[str] = mapped_column(String())
    attempt_count: Mapped[int] = mapped_column(Integer, default=0)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
