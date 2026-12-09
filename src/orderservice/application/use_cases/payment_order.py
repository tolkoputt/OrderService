from uuid import UUID

from orderservice.application.ports.uow import UnitOfWork
from orderservice.application.use_cases.notification_messages import (
    enqueue_order_status_notification,
)
from orderservice.domain.entities.enums import PaymentStatus
from orderservice.domain.exceptions import InvalidPaymentStatus, OrderNotFound


class PaymentOrderUseCase:
    def __init__(self, uow: UnitOfWork):
        self._uow = uow

    async def __call__(
        self,
        order_id: UUID,
        payment_status: str,
        cancellation_reason: str | None = None,
    ) -> None:
        try:
            status = PaymentStatus(payment_status)
        except ValueError as error:
            raise InvalidPaymentStatus(payment_status) from error

        async with self._uow() as uow:
            order = await uow.orders.get_for_update(order_id)
            if order is None:
                raise OrderNotFound(f"Order {order_id} not found")

            if status == PaymentStatus.SUCCEEDED:
                order.pay()
                await uow.outbox.send(order)
            else:
                order.cancel()

            await uow.orders.change_status(order)
            await enqueue_order_status_notification(
                uow.notifications,
                order,
                cancellation_reason,
            )
            await uow.commit()
