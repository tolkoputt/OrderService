import logging

from orderservice.application.ports.messaging import MessageProducer
from orderservice.application.ports.uow import UnitOfWork

logger = logging.getLogger(__name__)


class ProcessOutboxEventsUseCase:
    def __init__(
        self,
        unit_of_work: UnitOfWork,
        kafka_producer: MessageProducer,
        batch_size: int = 100,
    ) -> None:
        self._unit_of_work = unit_of_work
        self._kafka_producer = kafka_producer
        self._batch_size = batch_size

    async def __call__(self) -> None:
        async with self._unit_of_work() as uow:
            events = await uow.outbox.get_pending_events(limit=self._batch_size)

        if events:
            logger.info("Loaded %d pending Kafka outbox events", len(events))
        for event in events:
            try:
                logger.info("Publishing Kafka outbox event id=%s", event.id)
                await self._kafka_producer.send(
                    topic="student_system-order.events",
                    data=event.payload,
                )
                async with self._unit_of_work() as uow:
                    await uow.outbox.mark_as_sent(event.id)
                    await uow.commit()
            except Exception:
                logger.exception("Could not publish outbox event id=%s", event.id)
                raise

            logger.info("Marked Kafka outbox event as sent id=%s", event.id)
