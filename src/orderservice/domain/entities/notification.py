from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from orderservice.domain.entities.enums import NotificationStatus, OrderStatus


@dataclass
class OrderNotification:
    id: UUID
    order_id: UUID
    status: OrderStatus
    message: str
    idempotency_key: str
    delivery_status: NotificationStatus
    attempt_count: int
    last_error: str | None
    created_at: datetime
