from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID

from orderservice.domain.exceptions import InvalidItemError


@dataclass(frozen=True)
class Item:
    id: UUID
    name: str
    price: Decimal
    available_qty: int

    def __post_init__(self) -> None:
        if not self.price.is_finite() or self.price < 0:
            raise InvalidItemError("item price must be a finite non-negative amount")
        if self.available_qty < 0:
            raise InvalidItemError("available quantity must not be negative")
