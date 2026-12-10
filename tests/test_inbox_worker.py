import asyncio
from datetime import UTC, datetime
from uuid import uuid4

from orderservice.application.ports.messaging import KafkaMessage
from orderservice.application.use_cases.inbox import (
    ProcessInboxEventsUseCase,
    StoreKafkaMessageUseCase,
)
from orderservice.domain.entities.enums import InboxStatus, OrderStatus
from orderservice.domain.entities.inbox import InboxEvent
from orderservice.presentation.inbox_worker import kafka_ingest_worker
from tests.fakes import (
    FakeInboxRepository,
    FakeOrderRepository,
    FakeUnitOfWork,
    make_order,
)


def test_store_kafka_message_before_committing_offset() -> None:
    async def run() -> None:
        unit_of_work = FakeUnitOfWork()
        expected_message = KafkaMessage(
            topic="student_system-shipment.events",
            partition=2,
            offset=41,
            value=b'{"event_type":"order.shipped","order_id":"order-id"}',
        )

        class FakeKafkaConsumer:
            async def getone(self) -> KafkaMessage:
                return expected_message

            async def commit(self, message: KafkaMessage) -> None:
                assert unit_of_work.commit_count == 1
                assert message is expected_message

        use_case = StoreKafkaMessageUseCase(unit_of_work, FakeKafkaConsumer())
        await use_case()

        assert unit_of_work.inbox.messages == {
            ("student_system-shipment.events", 2, 41): {
                "event_type": "order.shipped",
                "order_id": "order-id",
            }
        }

    asyncio.run(run())


def test_failed_inbox_persistence_does_not_commit_kafka_offset() -> None:
    async def run() -> None:
        message = KafkaMessage(
            topic="shipping",
            partition=0,
            offset=9,
            value=b'{"event_type":"order.shipped","order_id":"id"}',
        )

        class FailingUnitOfWork(FakeUnitOfWork):
            async def commit(self) -> None:
                raise RuntimeError("database unavailable")

        class FakeKafkaConsumer:
            committed = False
            committed_message = None

            async def getone(self) -> KafkaMessage:
                return message

            async def commit(self, message: KafkaMessage) -> None:
                self.committed_message = message
                self.committed = True

        kafka_consumer = FakeKafkaConsumer()
        use_case = StoreKafkaMessageUseCase(FailingUnitOfWork(), kafka_consumer)

        try:
            await use_case()
        except RuntimeError as error:
            assert str(error) == "database unavailable"
        else:
            raise AssertionError("database error should propagate")

        assert not kafka_consumer.committed
        assert kafka_consumer.committed_message is None

    asyncio.run(run())


def test_ingest_worker_retries_same_kafka_message() -> None:
    async def run() -> None:
        stop_event = asyncio.Event()
        message = KafkaMessage(
            topic="shipping",
            partition=1,
            offset=22,
            value=b"{}",
        )

        class FakeUseCase:
            def __init__(self) -> None:
                self.receive_count = 0
                self.processed: list[KafkaMessage] = []

            async def receive(self) -> KafkaMessage:
                self.receive_count += 1
                return message

            async def process(self, message: KafkaMessage) -> None:
                self.processed.append(message)
                if len(self.processed) == 1:
                    raise RuntimeError("temporary database failure")
                stop_event.set()

        use_case = FakeUseCase()
        await kafka_ingest_worker(use_case, stop_event)

        assert use_case.receive_count == 1
        assert use_case.processed == [message, message]

    asyncio.run(run())


def test_ingest_worker_stops_while_waiting_for_kafka() -> None:
    async def run() -> None:
        stop_event = asyncio.Event()

        class WaitingUseCase:
            receive_cancelled = False

            async def receive(self) -> KafkaMessage:
                try:
                    await asyncio.Event().wait()
                except asyncio.CancelledError:
                    self.receive_cancelled = True
                    raise
                raise AssertionError("receive should be cancelled before returning")

            async def process(self, message: KafkaMessage) -> None:
                del message
                raise AssertionError("no Kafka message should be processed")

        use_case = WaitingUseCase()
        worker_task = asyncio.create_task(kafka_ingest_worker(use_case, stop_event))
        await asyncio.sleep(0)
        stop_event.set()
        await asyncio.wait_for(worker_task, timeout=1)

        assert use_case.receive_cancelled

    asyncio.run(run())


def test_process_shipping_event_and_mark_inbox_atomically() -> None:
    async def run() -> None:
        now = datetime.now(UTC)
        order = make_order(OrderStatus.PAID)
        event = InboxEvent(
            id=uuid4(),
            topic="student_system-shipment.events",
            partition=0,
            offset=1,
            payload={
                "event_type": "order.shipped",
                "order_id": str(order.id),
            },
            status=InboxStatus.PENDING,
            created_at=now,
            processing_error=None,
        )
        unit_of_work = FakeUnitOfWork(
            orders=FakeOrderRepository([order]),
            inbox=FakeInboxRepository([event]),
        )

        await ProcessInboxEventsUseCase(unit_of_work)()

        assert order.status == OrderStatus.SHIPPED
        assert event.status == InboxStatus.PROCESSED
        notification = unit_of_work.notifications.notifications[0]
        assert notification.status == OrderStatus.SHIPPED
        assert notification.message == "SHIPPED: Ваш заказ отправлен в доставку"
        assert unit_of_work.commit_count == 1

    asyncio.run(run())


def test_process_cancelled_shipping_event() -> None:
    async def run() -> None:
        now = datetime.now(UTC)
        order = make_order(OrderStatus.PAID)
        event = InboxEvent(
            id=uuid4(),
            topic="student_system-shipment.events",
            partition=0,
            offset=3,
            payload={
                "event_type": "order.cancelled",
                "order_id": str(order.id),
                "reason": "Shipment returned",
            },
            status=InboxStatus.PENDING,
            created_at=now,
            processing_error=None,
        )
        unit_of_work = FakeUnitOfWork(
            orders=FakeOrderRepository([order]),
            inbox=FakeInboxRepository([event]),
        )

        await ProcessInboxEventsUseCase(unit_of_work)()

        assert order.status == OrderStatus.CANCELLED
        assert event.status == InboxStatus.PROCESSED
        notification = unit_of_work.notifications.notifications[0]
        assert notification.status == OrderStatus.CANCELLED
        assert notification.message == (
            "CANCELLED: Ваш заказ отменен. Причина: Shipment returned"
        )
        assert unit_of_work.commit_count == 1

    asyncio.run(run())


def test_invalid_shipping_event_is_marked_failed() -> None:
    async def run() -> None:
        now = datetime.now(UTC)
        event = InboxEvent(
            id=uuid4(),
            topic="student_system-shipment.events",
            partition=0,
            offset=2,
            payload={"event_type": "order.unknown", "order_id": str(uuid4())},
            status=InboxStatus.PENDING,
            created_at=now,
            processing_error=None,
        )
        unit_of_work = FakeUnitOfWork(inbox=FakeInboxRepository([event]))

        await ProcessInboxEventsUseCase(unit_of_work)()

        assert event.status == InboxStatus.FAILED
        assert (
            event.processing_error == "Unsupported shipping event type: 'order.unknown'"
        )

    asyncio.run(run())
