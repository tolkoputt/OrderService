import asyncio
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any
from uuid import UUID, uuid4

import pytest

from orderservice.application.use_cases.create_order import CreateOrderUseCase
from orderservice.application.use_cases.get_order import GetOrderUseCase
from orderservice.application.use_cases.outbox import ProcessOutboxEventsUseCase
from orderservice.application.use_cases.payment_order import PaymentOrderUseCase
from orderservice.domain.entities.enums import OrderStatus, OutBoxStatus
from orderservice.domain.entities.item import Item
from orderservice.domain.entities.outbox import OutBoxEvent
from orderservice.domain.exceptions import (
    InvalidPaymentStatus,
    NotAvailableItem,
    OrderNotFound,
    PaymentClientError,
)
from tests.fakes import (
    FakeOrderRepository,
    FakeOutboxRepository,
    FakeUnitOfWork,
    make_order,
)


class FakeItemGateway:
    def __init__(self, item: Item | None) -> None:
        self.item = item
        self.requested_item_ids = []

    async def get(self, item_id: UUID) -> Item | None:
        self.requested_item_ids.append(item_id)
        return self.item


class FakePaymentGateway:
    def __init__(self, error: Exception | None = None) -> None:
        self.error = error
        self.requests = []

    async def create(self, order_id: UUID, amount: Decimal, idemp_key: str) -> None:
        self.requests.append(
            {"order_id": order_id, "amount": amount, "idemp_key": idemp_key}
        )
        if self.error:
            raise self.error


def test_create_order_persists_order_and_starts_payment() -> None:
    async def run() -> None:
        item_id = uuid4()
        item = Item(
            id=item_id,
            name="book",
            price=Decimal("12.50"),
            available_qty=4,
        )
        uow = FakeUnitOfWork()
        item_gateway = FakeItemGateway(item)
        payment_gateway = FakePaymentGateway()

        order = await CreateOrderUseCase(uow, item_gateway, payment_gateway)(
            user_id="user-1",
            quantity=2,
            item_id=item_id,
            idempotency_key="key-1",
        )

        assert order.status == OrderStatus.NEW
        assert uow.orders.orders[order.id] is order
        assert uow.orders.idempotency_keys["key-1"] == order.id
        assert payment_gateway.requests == [
            {
                "order_id": order.id,
                "amount": Decimal("25.00"),
                "idemp_key": "key-1",
            }
        ]
        assert len(uow.notifications.notifications) == 1
        notification = uow.notifications.notifications[0]
        assert notification.status == OrderStatus.NEW
        assert notification.message == "NEW: Ваш заказ создан и ожидает оплаты"
        assert notification.idempotency_key == f"order:{order.id}:NEW"
        assert uow.commit_count == 1

    asyncio.run(run())


def test_create_order_retries_payment_for_existing_new_idempotent_order() -> None:
    async def run() -> None:
        existing_order = make_order(OrderStatus.NEW)
        order_repo = FakeOrderRepository([existing_order])
        order_repo.idempotency_keys["key-1"] = existing_order.id
        item_gateway = FakeItemGateway(
            Item(
                id=existing_order.item_id,
                name="book",
                price=Decimal("12.50"),
                available_qty=0,
            )
        )
        payment_gateway = FakePaymentGateway()

        result = await CreateOrderUseCase(
            FakeUnitOfWork(orders=order_repo),
            item_gateway,
            payment_gateway,
        )(
            user_id="user-1",
            quantity=2,
            item_id=existing_order.item_id,
            idempotency_key="key-1",
        )

        assert result is existing_order
        assert item_gateway.requested_item_ids == [existing_order.item_id]
        assert payment_gateway.requests == [
            {
                "order_id": existing_order.id,
                "amount": Decimal(str(existing_order.quantity * Decimal("12.50"))),
                "idemp_key": "key-1",
            }
        ]

    asyncio.run(run())


@pytest.mark.parametrize(
    ("item", "quantity"),
    [
        (None, 1),
        (
            Item(
                id=uuid4(),
                name="book",
                price=Decimal("1.00"),
                available_qty=1,
            ),
            2,
        ),
    ],
)
def test_create_order_rejects_missing_or_insufficient_item(
    item: Item | None, quantity: int
) -> None:
    async def run() -> None:
        payment_gateway = FakePaymentGateway()
        use_case = CreateOrderUseCase(
            FakeUnitOfWork(),
            FakeItemGateway(item),
            payment_gateway,
        )

        with pytest.raises(NotAvailableItem):
            await use_case(
                user_id="user-1",
                quantity=quantity,
                item_id=item.id if item else uuid4(),
                idempotency_key="key-1",
            )

        assert not payment_gateway.requests

    asyncio.run(run())


def test_create_order_persists_before_payment_and_retries_failed_payment() -> None:
    async def run() -> None:
        item = Item(
            id=uuid4(),
            name="book",
            price=Decimal("1.00"),
            available_qty=3,
        )
        uow = FakeUnitOfWork()
        failing_use_case = CreateOrderUseCase(
            uow,
            FakeItemGateway(item),
            FakePaymentGateway(PaymentClientError("service unavailable")),
        )

        with pytest.raises(PaymentClientError):
            await failing_use_case(
                user_id="user-1",
                quantity=1,
                item_id=item.id,
                idempotency_key="key-1",
            )

        assert len(uow.orders.orders) == 1
        assert uow.commit_count == 1
        order = next(iter(uow.orders.orders.values()))

        payment_gateway = FakePaymentGateway()
        retry_use_case = CreateOrderUseCase(
            uow,
            FakeItemGateway(item),
            payment_gateway,
        )
        assert (
            await retry_use_case(
                user_id="user-1",
                quantity=1,
                item_id=item.id,
                idempotency_key="key-1",
            )
            is order
        )
        assert payment_gateway.requests[0]["order_id"] == order.id

    asyncio.run(run())


def test_get_order_returns_order() -> None:
    async def run() -> None:
        order = make_order(OrderStatus.NEW)
        result = await GetOrderUseCase(
            FakeUnitOfWork(orders=FakeOrderRepository([order]))
        )(order.id)

        assert result is order

    asyncio.run(run())


def test_get_order_raises_when_missing() -> None:
    async def run() -> None:
        with pytest.raises(OrderNotFound):
            await GetOrderUseCase(FakeUnitOfWork())(uuid4())

    asyncio.run(run())


def test_payment_success_marks_order_paid_and_creates_outbox_event() -> None:
    async def run() -> None:
        order = make_order(OrderStatus.NEW)
        outbox = FakeOutboxRepository()
        uow = FakeUnitOfWork(
            orders=FakeOrderRepository([order]),
            outbox=outbox,
        )

        await PaymentOrderUseCase(uow)(order.id, "succeeded")

        assert order.status == OrderStatus.PAID
        assert outbox.sent_orders == [order]
        notification = uow.notifications.notifications[0]
        assert notification.status == OrderStatus.PAID
        assert notification.message == (
            "PAID: Ваш заказ успешно оплачен и готов к отправке"
        )
        assert uow.commit_count == 1

    asyncio.run(run())


def test_payment_failure_cancels_order_without_outbox_event() -> None:
    async def run() -> None:
        order = make_order(OrderStatus.NEW)
        outbox = FakeOutboxRepository()

        uow = FakeUnitOfWork(
            orders=FakeOrderRepository([order]),
            outbox=outbox,
        )
        await PaymentOrderUseCase(uow)(
            order.id,
            "failed",
            cancellation_reason="Payment processing failed",
        )

        assert order.status == OrderStatus.CANCELLED
        assert not outbox.sent_orders
        notification = uow.notifications.notifications[0]
        assert notification.status == OrderStatus.CANCELLED
        assert (
            notification.message
            == "CANCELLED: Ваш заказ отменен. Причина: Payment processing failed"
        )

    asyncio.run(run())


def test_payment_callback_rejects_unknown_status() -> None:
    async def run() -> None:
        with pytest.raises(InvalidPaymentStatus):
            await PaymentOrderUseCase(FakeUnitOfWork())(uuid4(), "pending")

    asyncio.run(run())


def test_payment_callback_rejects_missing_order() -> None:
    async def run() -> None:
        with pytest.raises(OrderNotFound):
            await PaymentOrderUseCase(FakeUnitOfWork())(uuid4(), "succeeded")

    asyncio.run(run())


@pytest.mark.parametrize(
    ("final_status", "payment_status"),
    [(OrderStatus.PAID, "succeeded"), (OrderStatus.CANCELLED, "failed")],
)
def test_repeated_payment_callback_is_successful_noop(
    final_status: OrderStatus,
    payment_status: str,
) -> None:
    async def run() -> None:
        order = make_order(final_status)
        outbox = FakeOutboxRepository()
        uow = FakeUnitOfWork(
            orders=FakeOrderRepository([order]),
            outbox=outbox,
        )

        await PaymentOrderUseCase(uow)(order.id, payment_status)

        assert order.status == final_status
        assert not outbox.sent_orders
        assert not uow.notifications.notifications
        assert uow.commit_count == 0

    asyncio.run(run())


def test_outbox_publishes_and_marks_events_sent() -> None:
    async def run() -> None:
        now = datetime.now(UTC)
        event = OutBoxEvent(
            id=uuid4(),
            payload={"event_type": "order.paid"},
            status=OutBoxStatus.PENDING,
            created_at=now,
        )
        outbox = FakeOutboxRepository([event])

        class FakeProducer:
            def __init__(self) -> None:
                self.sent_messages: list[tuple[str, dict[str, Any], int]] = []

            async def send(self, topic, data, max_retries=3) -> None:
                self.sent_messages.append((topic, data, max_retries))

        producer = FakeProducer()
        await ProcessOutboxEventsUseCase(
            FakeUnitOfWork(outbox=outbox),
            producer,
            topic="student_system-order.events",
        )()

        assert producer.sent_messages == [
            ("student_system-order.events", {"event_type": "order.paid"}, 3)
        ]
        assert not outbox.pending_events

    asyncio.run(run())


def test_outbox_send_failure_leaves_event_pending_and_continues_batch() -> None:
    async def run() -> None:
        events = [
            OutBoxEvent(
                id=uuid4(),
                payload={"event_type": "order.paid", "order_id": "failed"},
                status=OutBoxStatus.PENDING,
                created_at=datetime.now(UTC),
            ),
            OutBoxEvent(
                id=uuid4(),
                payload={"event_type": "order.paid", "order_id": "succeeded"},
                status=OutBoxStatus.PENDING,
                created_at=datetime.now(UTC),
            ),
        ]
        outbox = FakeOutboxRepository(events)

        class FailingProducer:
            def __init__(self) -> None:
                self.attempted_order_ids: list[str] = []

            async def send(self, topic, data, max_retries=3) -> None:
                del topic, max_retries
                self.attempted_order_ids.append(data["order_id"])
                if data["order_id"] == "failed":
                    raise RuntimeError("Kafka unavailable")

        producer = FailingProducer()
        await ProcessOutboxEventsUseCase(
            FakeUnitOfWork(outbox=outbox),
            producer,
            topic="student_system-order.events",
        )()

        assert producer.attempted_order_ids == ["failed", "succeeded"]
        assert outbox.pending_events == [events[0]]

    asyncio.run(run())
