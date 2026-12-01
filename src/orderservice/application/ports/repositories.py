from typing import Protocol
from uuid import UUID

from orderservice.domain.entities.order import Order


class OrderRepository(Protocol):
    async def create(self, order: Order): ...
    async def get(self, order_id: UUID): ...
