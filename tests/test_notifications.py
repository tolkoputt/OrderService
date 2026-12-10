import asyncio
import logging
from uuid import uuid4

from orderservice.application.use_cases.notifications import (
    ProcessPendingNotificationsUseCase,
)
from orderservice.domain.entities.enums import NotificationStatus, OrderStatus
from orderservice.domain.exceptions import NotificationServiceError
from tests.fakes import FakeUnitOfWork


def test_notification_dispatch_sends_stable_key_and_marks_sent() -> None:
    async def run() -> None:
        uow = FakeUnitOfWork()
        await uow.notifications.enqueue(
            order_id=uuid4(),
            status=OrderStatus.NEW,
            message="NEW: Ваш заказ создан и ожидает оплаты",
            idempotency_key="order:example:NEW",
        )
        notification = uow.notifications.notifications[0]

        class FakeSender:
            def __init__(self) -> None:
                self.requests = []

            async def send_notification(
                self,
                message: str,
                reference_id: str,
                idempotency_key: str,
            ) -> None:
                self.requests.append((message, reference_id, idempotency_key))

        sender = FakeSender()
        await ProcessPendingNotificationsUseCase(uow, sender)()

        assert sender.requests == [
            (
                "NEW: Ваш заказ создан и ожидает оплаты",
                str(notification.order_id),
                "order:example:NEW",
            )
        ]
        assert notification.delivery_status == NotificationStatus.SENT
        assert notification.attempt_count == 0
        assert uow.commit_count == 1

    asyncio.run(run())


def test_notification_failure_is_logged_and_left_pending_for_retry(caplog) -> None:
    async def run() -> None:
        uow = FakeUnitOfWork()
        await uow.notifications.enqueue(
            order_id=uuid4(),
            status=OrderStatus.PAID,
            message="PAID: Ваш заказ успешно оплачен и готов к отправке",
            idempotency_key="order:example:PAID",
        )
        notification = uow.notifications.notifications[0]

        class FailingSender:
            async def send_notification(
                self,
                message: str,
                reference_id: str,
                idempotency_key: str,
            ) -> None:
                del message, reference_id, idempotency_key
                raise NotificationServiceError("service unavailable")

        with caplog.at_level(
            logging.ERROR,
            logger="orderservice.application.use_cases.notifications",
        ):
            await ProcessPendingNotificationsUseCase(uow, FailingSender())()

        assert notification.delivery_status == NotificationStatus.PENDING
        assert notification.attempt_count == 1
        assert notification.last_error == "service unavailable"
        assert uow.commit_count == 1
        assert "Notification delivery failed" in caplog.text

    asyncio.run(run())


def test_same_order_status_notification_is_enqueued_only_once() -> None:
    async def run() -> None:
        uow = FakeUnitOfWork()
        order_id = uuid4()
        for _ in range(2):
            await uow.notifications.enqueue(
                order_id=order_id,
                status=OrderStatus.SHIPPED,
                message="SHIPPED: Ваш заказ отправлен в доставку",
                idempotency_key=f"order:{order_id}:SHIPPED",
            )

        assert len(uow.notifications.notifications) == 1

    asyncio.run(run())
