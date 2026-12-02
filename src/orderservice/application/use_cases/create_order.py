from datetime import UTC, datetime
from uuid import UUID, uuid4

from orderservice.application.ports.item_gateway import ItemGateway
from orderservice.application.ports.uow import UnitOfWork
from orderservice.domain.entities.enums import OrderStatus
from orderservice.domain.entities.order import Order
from orderservice.domain.exceptions import NotAvailableItem


class CreateOrderUseCase:
    def __init__(self, uow: UnitOfWork, item_gateway: ItemGateway):
        self._uow = uow
        self._item_gateway = item_gateway

    async def __call__(
        self, user_id: str, quantity: int, item_id: UUID, idempotency_key: str
    ) -> Order:
        async with self._uow() as uow:
            res = await uow.orders.check_idemp(idemp_key=idempotency_key)
            if res:
                return res

        order = Order(
            id=uuid4(),
            user_id=user_id,
            quantity=quantity,
            item_id=item_id,
            status=OrderStatus.NEW,
            created_at=datetime.now(UTC),
            updated_at=datetime.now(UTC),
        )

        item = await self._item_gateway.get(order.item_id)

        if not item:
            raise NotAvailableItem
        if not order.quantity <= item.available_qty:
            raise NotAvailableItem

        async with self._uow() as uow:
            await uow.orders.create(order, idempotency_key)

            await uow.commit()
            return order
