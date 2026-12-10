from datetime import UTC, datetime
from uuid import UUID, uuid4

from orderservice.application.ports.item_gateway import ItemGateway
from orderservice.application.ports.payment_gateway import PaymentGateway
from orderservice.application.ports.uow import UnitOfWork
from orderservice.application.use_cases.notification_messages import (
    enqueue_order_status_notification,
)
from orderservice.domain.entities.enums import OrderStatus
from orderservice.domain.entities.order import Order
from orderservice.domain.exceptions import NotAvailableItem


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

    async def _create_payment(
        self,
        order: Order,
        idempotency_key: str,
        *,
        validate_available_quantity: bool,
    ) -> None:
        item = await self._item_gateway.get(order.item_id)
        if item is None:
            raise NotAvailableItem
        if validate_available_quantity and order.quantity > item.available_qty:
            raise NotAvailableItem

        await self._payment_gateway.create(
            order_id=order.id,
            amount=order.quantity * item.price,
            idemp_key=idempotency_key,
        )

    async def __call__(
        self, user_id: str, quantity: int, item_id: UUID, idempotency_key: str
    ) -> Order:
        async with self._uow() as uow:
            existing_order = await uow.orders.check_idemp(idemp_key=idempotency_key)

        if existing_order is not None:
            if existing_order.status == OrderStatus.NEW:
                await self._create_payment(
                    existing_order,
                    idempotency_key,
                    validate_available_quantity=False,
                )
            return existing_order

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
        if item is None:
            raise NotAvailableItem
        if order.quantity > item.available_qty:
            raise NotAvailableItem

        async with self._uow() as uow:
            persisted_order = await uow.orders.create(order, idempotency_key)
            if persisted_order.id == order.id:
                await enqueue_order_status_notification(uow.notifications, order)
                await uow.commit()

        if persisted_order.id == order.id:
            await self._payment_gateway.create(
                order_id=order.id,
                amount=order.quantity * item.price,
                idemp_key=idempotency_key,
            )
        elif persisted_order.status == OrderStatus.NEW:
            await self._create_payment(
                persisted_order,
                idempotency_key,
                validate_available_quantity=False,
            )

        return persisted_order
