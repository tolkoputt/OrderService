from typing import Protocol
from uuid import UUID

from orderservice.domain.entities.order import Order


class OrderRepository(Protocol):
    async def check_idemp(self, idemp_key: str) -> Order | None: ...
    async def create(self, order: Order, idemp_key: str): ...
    async def get(self, order_id: UUID): ...
