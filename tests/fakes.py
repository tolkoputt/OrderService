from contextlib import asynccontextmanager
from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from orderservice.domain.entities.enums import (
    InboxStatus,
    NotificationStatus,
    OrderStatus,
)
from orderservice.domain.entities.inbox import InboxEvent
from orderservice.domain.entities.notification import OrderNotification
from orderservice.domain.entities.order import Order


class FakeOrderRepository:
    def __init__(self, orders: list[Order] | None = None) -> None:
        self.orders = {order.id: order for order in orders or []}
        self.idempotency_keys: dict[str, UUID] = {}

    async def check_idemp(self, idemp_key: str) -> Order | None:
        order_id = self.idempotency_keys.get(idemp_key)
        return self.orders.get(order_id) if order_id is not None else None

    async def create(self, order: Order, idemp_key: str) -> Order:
        existing = await self.check_idemp(idemp_key)
        if existing is not None:
            return existing
        self.orders[order.id] = order
        self.idempotency_keys[idemp_key] = order.id
        return order

    async def get(self, order_id: UUID) -> Order | None:
        return self.orders.get(order_id)

    async def get_for_update(self, order_id: UUID) -> Order | None:
        return await self.get(order_id)

    async def change_status(self, order: Order) -> None:
        self.orders[order.id] = order


class FakeOutboxRepository:
    def __init__(self, pending_events: list[Any] | None = None) -> None:
        self.pending_events = pending_events or []
        self.sent_orders: list[Order] = []

    async def enqueue_paid_event(self, order: Order) -> None:
        self.sent_orders.append(order)

    async def get_pending_events(self, limit: int = 100) -> list[Any]:
        return self.pending_events[:limit]

    async def mark_as_sent(self, event_id: UUID) -> None:
        self.pending_events = [
            event for event in self.pending_events if event.id != event_id
        ]


class FakeInboxRepository:
    def __init__(self, events: list[InboxEvent] | None = None) -> None:
        self.events = events or []
        self.messages: dict[tuple[str, int, int], dict[str, Any]] = {}

    async def store_message(
        self, topic: str, partition: int, offset: int, payload: dict[str, Any]
    ) -> None:
        self.messages.setdefault((topic, partition, offset), payload)

    async def get_pending_events(self, limit: int = 100) -> list[InboxEvent]:
        pending = [
            event for event in self.events if event.status == InboxStatus.PENDING
        ]
        return pending[:limit]

    async def get_pending_event_for_update(self, event_id: UUID) -> InboxEvent | None:
        return next(
            (
                event
                for event in self.events
                if event.id == event_id and event.status == InboxStatus.PENDING
            ),
            None,
        )

    async def mark_as_processed(self, event_id: UUID) -> None:
        event = self._find_event(event_id)
        event.status = InboxStatus.PROCESSED
        event.processing_error = None

    async def mark_as_failed(self, event_id: UUID, error: str) -> None:
        event = self._find_event(event_id)
        event.status = InboxStatus.FAILED
        event.processing_error = error

    def _find_event(self, event_id: UUID) -> InboxEvent:
        event = next(event for event in self.events if event.id == event_id)
        return event


class FakeNotificationRepository:
    def __init__(
        self, pending_notifications: list[OrderNotification] | None = None
    ) -> None:
        self.notifications = pending_notifications or []
        self.keys = {event.idempotency_key for event in self.notifications}

    async def enqueue(
        self,
        order_id: UUID,
        status: OrderStatus,
        message: str,
        idempotency_key: str,
    ) -> None:
        if idempotency_key in self.keys:
            return
        self.keys.add(idempotency_key)
        self.notifications.append(
            OrderNotification(
                id=uuid4(),
                order_id=order_id,
                status=status,
                message=message,
                idempotency_key=idempotency_key,
                delivery_status=NotificationStatus.PENDING,
                attempt_count=0,
                last_error=None,
                created_at=datetime.now(UTC),
            )
        )

    async def get_pending(self, limit: int = 100) -> list[OrderNotification]:
        pending = [
            event
            for event in self.notifications
            if event.delivery_status == NotificationStatus.PENDING
        ]
        return pending[:limit]

    async def get_pending_for_update(
        self, notification_id: UUID
    ) -> OrderNotification | None:
        return next(
            (
                event
                for event in self.notifications
                if event.id == notification_id
                and event.delivery_status == NotificationStatus.PENDING
            ),
            None,
        )

    async def mark_as_sent(self, notification_id: UUID) -> None:
        notification = self._find_notification(notification_id)
        notification.delivery_status = NotificationStatus.SENT
        notification.last_error = None

    async def record_failure(self, notification_id: UUID, error: str) -> None:
        notification = self._find_notification(notification_id)
        notification.attempt_count += 1
        notification.last_error = error

    def _find_notification(self, notification_id: UUID) -> OrderNotification:
        return next(
            event for event in self.notifications if event.id == notification_id
        )


class FakeUnitOfWork:
    def __init__(
        self,
        orders: FakeOrderRepository | None = None,
        outbox: FakeOutboxRepository | None = None,
        inbox: FakeInboxRepository | None = None,
        notifications: FakeNotificationRepository | None = None,
    ) -> None:
        self.orders = orders or FakeOrderRepository()
        self.outbox = outbox or FakeOutboxRepository()
        self.inbox = inbox or FakeInboxRepository()
        self.notifications = notifications or FakeNotificationRepository()
        self.commit_count = 0

    @asynccontextmanager
    async def __call__(self):
        yield self

    async def commit(self) -> None:
        self.commit_count += 1


def make_order(
    status: OrderStatus,
    order_id: UUID | None = None,
    item_id: UUID | None = None,
    created_at: datetime | None = None,
) -> Order:
    now = created_at or datetime.now(UTC)
    return Order(
        id=order_id or uuid4(),
        user_id="user-1",
        quantity=2,
        item_id=item_id or uuid4(),
        status=status,
        created_at=now,
        updated_at=now,
    )
