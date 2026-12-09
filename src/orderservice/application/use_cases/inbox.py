import json
import logging
from typing import Any
from uuid import UUID

from orderservice.application.ports.messaging import KafkaMessage, MessageConsumer
from orderservice.application.ports.uow import UnitOfWork
from orderservice.application.use_cases.notification_messages import (
    enqueue_order_status_notification,
    normalize_cancellation_reason,
)
from orderservice.domain.exceptions import InvalidStatusTransitionError

logger = logging.getLogger(__name__)


class StoreKafkaMessageUseCase:
    def __init__(
        self,
        unit_of_work: UnitOfWork,
        kafka_consumer: MessageConsumer,
    ) -> None:
        self._unit_of_work = unit_of_work
        self._kafka_consumer = kafka_consumer

    async def receive(self) -> KafkaMessage:
        return await self._kafka_consumer.getone()

    @staticmethod
    def _decode_payload(message: KafkaMessage) -> dict[str, Any]:
        if message.value is None:
            raise ValueError("Kafka message has a null value")

        try:
            payload = json.loads(message.value.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as error:
            raise ValueError(
                f"Invalid JSON at {message.topic}:{message.partition}:{message.offset}"
            ) from error

        if not isinstance(payload, dict):
            raise TypeError("Kafka event payload must be a JSON object")
        return payload

    async def process(self, message: KafkaMessage) -> None:
        payload = self._decode_payload(message)

        async with self._unit_of_work() as uow:
            await uow.inbox.store_message(
                topic=message.topic,
                partition=message.partition,
                offset=message.offset,
                payload=payload,
            )
            await uow.commit()

        logger.info(
            "Persisted Kafka message in inbox topic=%s partition=%d offset=%d",
            message.topic,
            message.partition,
            message.offset,
        )
        await self._kafka_consumer.commit(message)

    async def __call__(self) -> None:
        await self.process(await self.receive())


class ProcessInboxEventsUseCase:
    def __init__(
        self,
        unit_of_work: UnitOfWork,
        batch_size: int = 100,
    ) -> None:
        self._unit_of_work = unit_of_work
        self._batch_size = batch_size

    async def __call__(self) -> None:
        async with self._unit_of_work() as uow:
            events = await uow.inbox.get_pending_events(limit=self._batch_size)

        for pending_event in events:
            try:
                async with self._unit_of_work() as uow:
                    event = await uow.inbox.get_pending_event_for_update(
                        pending_event.id
                    )
                    if event is None:
                        continue

                    try:
                        if not isinstance(event.payload, dict):
                            raise TypeError(
                                "Shipping event payload must be a JSON object"
                            )
                        event_type = event.payload.get("event_type")
                        if event_type not in {"order.shipped", "order.cancelled"}:
                            raise ValueError(
                                f"Unsupported shipping event type: {event_type!r}"
                            )

                        order_id = UUID(str(event.payload["order_id"]))
                        order = await uow.orders.get_for_update(order_id)
                        if order is None:
                            raise ValueError(f"Order {order_id} not found")

                        if event_type == "order.shipped":
                            order.ship()
                        elif event_type == "order.cancelled":
                            order.cancel()
                    except (
                        InvalidStatusTransitionError,
                        KeyError,
                        TypeError,
                        ValueError,
                    ) as error:
                        await uow.inbox.mark_as_failed(event.id, str(error))
                        await uow.commit()
                        logger.error(
                            "Inbox event marked failed id=%s topic=%s "
                            "partition=%d offset=%d error=%s",
                            event.id,
                            event.topic,
                            event.partition,
                            event.offset,
                            error,
                        )
                        continue

                    await uow.orders.change_status(order)
                    await enqueue_order_status_notification(
                        uow.notifications,
                        order,
                        normalize_cancellation_reason(event.payload.get("reason")),
                    )
                    await uow.inbox.mark_as_processed(event.id)
                    await uow.commit()
                    logger.info(
                        "Processed inbox event id=%s topic=%s partition=%d "
                        "offset=%d order_id=%s event_type=%s",
                        event.id,
                        event.topic,
                        event.partition,
                        event.offset,
                        order.id,
                        event_type,
                    )
            except Exception:
                logger.exception(
                    "Could not process inbox event id=%s; it will be retried",
                    pending_event.id,
                )
