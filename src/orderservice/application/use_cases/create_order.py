from datetime import UTC, datetime
from uuid import UUID, uuid4

from orderservice.application.ports.item_gateway import ItemGateway
from orderservice.application.ports.payment_gateway import PaymentGateway
from orderservice.application.ports.uow import UnitOfWork
from orderservice.domain.entities.enums import OrderStatus
from orderservice.domain.entities.order import Order
from orderservice.domain.exceptions import NotAvailableItem, PaymentClientError


class CreateOrderUseCase:
    def __init__(
        self,
        uow: UnitOfWork,
        item_gateway: ItemGateway,
        payment_gateway: PaymentGateway,
    ):
        self._uow = uow
        self._item_gateway = item_gateway
        self._payment_gateway = payment_gateway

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

        try:
            await self._payment_gateway.create(
                order_id=order.id,
                amount=order.quantity * item.price,
                idemp_key=idempotency_key,
            )
        except PaymentClientError:
            raise PaymentClientError

        async with self._uow() as uow:
            await uow.orders.create(order, idempotency_key)
            await uow.outbox.send(order)
            await uow.commit()

        return order
