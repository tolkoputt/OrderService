from typing import Protocol
from uuid import UUID


class PaymentOrderHandler(Protocol):
    async def __call__(
        self,
        *,
        order_id: UUID,
        payment_status: str,
        cancellation_reason: str | None = None,
    ) -> None: ...
