import logging

from orderservice.application.ports.messaging import MessageProducer
from orderservice.application.ports.uow import UnitOfWork

logger = logging.getLogger(__name__)


class ProcessOutboxEventsUseCase:
    def __init__(
        self,
        unit_of_work: UnitOfWork,
        kafka_producer: MessageProducer,
        topic: str,
        batch_size: int = 100,
    ) -> None:
        self._unit_of_work = unit_of_work
        self._kafka_producer = kafka_producer
        self._topic = topic
        self._batch_size = batch_size

    async def __call__(self) -> None:
        async with self._unit_of_work() as uow:
            events = await uow.outbox.get_pending_events(limit=self._batch_size)

            if events:
                logger.info("Loaded %d pending Kafka outbox events", len(events))

            sent_count = 0
            failed_count = 0
            for event in events:
                logger.info("Publishing Kafka outbox event id=%s", event.id)
                try:
                    await self._kafka_producer.send(
                        topic=self._topic,
                        data=event.payload,
                    )
                except Exception:
                    failed_count += 1
                    logger.exception(
                        "Could not publish outbox event id=%s; continuing batch",
                        event.id,
                    )
                    continue

                await uow.outbox.mark_as_sent(event.id)
                sent_count += 1
                logger.info("Marked Kafka outbox event as sent id=%s", event.id)

            if sent_count:
                await uow.commit()

        if events:
            logger.info(
                "Kafka outbox batch finished sent=%d failed=%d",
                sent_count,
                failed_count,
            )
