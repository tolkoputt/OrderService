from uuid import UUID

from orderservice.application.ports.uow import UnitOfWork
from orderservice.domain.entities.order import Order
from orderservice.domain.exceptions import OrderNotFound


class GetOrderUseCase:
    def __init__(self, uow: UnitOfWork):
        self._uow = uow

    async def __call__(self, order_id: UUID) -> Order | None:

        async with self._uow() as uow:
            order = await uow.orders.get(order_id)
            await uow.commit()
            if order is not None:
                return order
            raise OrderNotFound
