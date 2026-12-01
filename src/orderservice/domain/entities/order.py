from dataclasses import dataclass
from datetime import UTC, datetime
from uuid import UUID

from orderservice.domain.entities.enums import OrderStatus
from orderservice.domain.exceptions import (
    InvalidOrderError,
    InvalidStatusTransitionError,
)


@dataclass
class Order:
    id: UUID
    user_id: str
    quantity: int
    item_id: UUID
    status: OrderStatus
    created_at: datetime
    updated_at: datetime

    def __post_init__(self) -> None:
        if self.quantity <= 0:
            raise InvalidOrderError("quantity must be positive")

    def pay(self) -> None:
        if self.status != OrderStatus.NEW:
            raise InvalidStatusTransitionError(
                f"cannot pay order in status {self.status}"
            )
        self.status = OrderStatus.PAID
        self.updated_at = datetime.now(UTC)

    def ship(self) -> None:
        if self.status != OrderStatus.PAID:
            raise InvalidStatusTransitionError(
                f"cannot ship order in status {self.status}"
            )
        self.status = OrderStatus.SHIPPED
        self.updated_at = datetime.now(UTC)

    def cancel(self) -> None:
        if self.status not in (OrderStatus.NEW, OrderStatus.PAID):
            raise InvalidStatusTransitionError(
                f"cannot cancel order in status {self.status}"
            )
        self.status = OrderStatus.CANCELLED
        self.updated_at = datetime.now(UTC)
