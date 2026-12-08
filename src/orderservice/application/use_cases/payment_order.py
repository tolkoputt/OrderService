from uuid import UUID

from orderservice.application.ports.uow import UnitOfWork
from orderservice.domain.exceptions import OrderNotFound


class PaymentOrderUseCase:
    def __init__(self, uow: UnitOfWork):
        self._uow = uow

    async def __call__(self, order_id: UUID, payment_status: str):

        async with self._uow() as uow:
            order = await uow.orders.get(order_id)

        if not order:
            raise OrderNotFound

        if payment_status == "succeeded":
            order.pay()
        if payment_status == "failed":
            order.cancel()

        async with self._uow() as uow:
            await uow.orders.change_status(order)
            await uow.outbox.send(order)
            await uow.commit()
