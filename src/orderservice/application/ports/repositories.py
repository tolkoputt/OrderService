from typing import Any, Protocol
from uuid import UUID

from orderservice.domain.entities.enums import OrderStatus
from orderservice.domain.entities.inbox import InboxEvent
from orderservice.domain.entities.notification import OrderNotification
from orderservice.domain.entities.order import Order
from orderservice.domain.entities.outbox import OutBoxEvent


class OrderRepository(Protocol):
    async def check_idemp(self, idemp_key: str) -> Order | None: ...

    async def create(self, order: Order, idemp_key: str) -> Order: ...

    async def get(self, order_id: UUID) -> Order | None: ...

    async def get_for_update(self, order_id: UUID) -> Order | None: ...

    async def change_status(self, order: Order) -> None: ...


class OutBoxRepository(Protocol):
    async def enqueue_paid_event(self, order: Order) -> None: ...

    async def get_pending_events(self, limit: int = 100) -> list[OutBoxEvent]: ...

    async def mark_as_sent(self, event_id: UUID) -> None: ...


class InboxRepository(Protocol):
    async def store_message(
        self, topic: str, partition: int, offset: int, payload: dict[str, Any]
    ) -> None: ...

    async def get_pending_events(self, limit: int = 100) -> list[InboxEvent]: ...

    async def get_pending_event_for_update(
        self, event_id: UUID
    ) -> InboxEvent | None: ...

    async def mark_as_processed(self, event_id: UUID) -> None: ...

    async def mark_as_failed(self, event_id: UUID, error: str) -> None: ...


class NotificationRepository(Protocol):
    async def enqueue(
        self,
        order_id: UUID,
        status: OrderStatus,
        message: str,
        idempotency_key: str,
    ) -> None: ...

    async def get_pending(self, limit: int = 100) -> list[OrderNotification]: ...

    async def get_pending_for_update(
        self, notification_id: UUID
    ) -> OrderNotification | None: ...

    async def mark_as_sent(self, notification_id: UUID) -> None: ...

    async def record_failure(self, notification_id: UUID, error: str) -> None: ...
