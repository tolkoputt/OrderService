from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import and_, exists, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import aliased

from orderservice.domain.entities.enums import NotificationStatus, OrderStatus
from orderservice.domain.entities.notification import OrderNotification
from orderservice.infrastructure.persistence.models import OrderNotificationModel


class NotificationRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _to_entity(model: OrderNotificationModel) -> OrderNotification:
        return OrderNotification(
            id=model.id,
            order_id=model.order_id,
            status=OrderStatus(model.status),
            message=model.message,
            idempotency_key=model.idempotency_key,
            delivery_status=NotificationStatus(model.delivery_status),
            attempt_count=model.attempt_count,
            last_error=model.last_error,
            created_at=model.created_at,
        )

    async def enqueue(
        self,
        order_id: UUID,
        status: OrderStatus,
        message: str,
        idempotency_key: str,
    ) -> None:
        stmt = (
            insert(OrderNotificationModel)
            .values(
                id=uuid4(),
                order_id=order_id,
                status=status.value,
                message=message,
                idempotency_key=idempotency_key,
                delivery_status=NotificationStatus.PENDING,
                attempt_count=0,
                last_error=None,
                created_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(constraint="uq_order_notifications_idempotency_key")
        )
        await self._session.execute(stmt)

    async def get_pending(self, limit: int = 100) -> list[OrderNotification]:
        earlier_notification = aliased(OrderNotificationModel)
        earlier_pending = exists(
            select(1).where(
                earlier_notification.order_id == OrderNotificationModel.order_id,
                earlier_notification.delivery_status == NotificationStatus.PENDING,
                or_(
                    earlier_notification.created_at < OrderNotificationModel.created_at,
                    and_(
                        earlier_notification.created_at
                        == OrderNotificationModel.created_at,
                        earlier_notification.id < OrderNotificationModel.id,
                    ),
                ),
            )
        )
        stmt = (
            select(OrderNotificationModel)
            .where(
                OrderNotificationModel.delivery_status == NotificationStatus.PENDING,
                ~earlier_pending,
            )
            .order_by(OrderNotificationModel.created_at, OrderNotificationModel.id)
            .limit(limit)
        )
        result = await self._session.execute(stmt)
        return [self._to_entity(model) for model in result.scalars().all()]

    async def get_pending_for_update(
        self, notification_id: UUID
    ) -> OrderNotification | None:
        stmt = (
            select(OrderNotificationModel)
            .where(
                OrderNotificationModel.id == notification_id,
                OrderNotificationModel.delivery_status == NotificationStatus.PENDING,
            )
            .with_for_update()
        )
        result = await self._session.execute(stmt)
        model = result.scalar_one_or_none()
        return self._to_entity(model) if model else None

    async def mark_as_sent(self, notification_id: UUID) -> None:
        stmt = (
            update(OrderNotificationModel)
            .where(OrderNotificationModel.id == notification_id)
            .values(
                delivery_status=NotificationStatus.SENT,
                last_error=None,
            )
            .returning(OrderNotificationModel.id)
        )
        result = await self._session.execute(stmt)
        if result.scalar_one_or_none() is None:
            raise ValueError(f"Notification {notification_id} not found")

    async def record_failure(self, notification_id: UUID, error: str) -> None:
        stmt = (
            update(OrderNotificationModel)
            .where(OrderNotificationModel.id == notification_id)
            .values(
                attempt_count=OrderNotificationModel.attempt_count + 1,
                last_error=error,
            )
            .returning(OrderNotificationModel.id)
        )
        result = await self._session.execute(stmt)
        if result.scalar_one_or_none() is None:
            raise ValueError(f"Notification {notification_id} not found")
