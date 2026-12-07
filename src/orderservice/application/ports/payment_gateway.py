from decimal import Decimal
from typing import Protocol
from uuid import UUID


class PaymentGateway(Protocol):
    async def create(self, order_id: UUID, amount: Decimal, idemp_key: str): ...
