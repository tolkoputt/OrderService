import asyncio
import logging

from dependency_injector.wiring import Provide, inject

from orderservice.container import ApplicationContainer
from orderservice.infrastructure.messaging.kafka_producer import KafkaProducer
from orderservice.infrastructure.persistence.uow import UnitOfWork

logger = logging.getLogger(__name__)


class ProcessOutboxEventsUseCase:
    @inject
    def __init__(
        self,
        unit_of_work: UnitOfWork = Provide[ApplicationContainer.infra.uow],
        kafka_producer: KafkaProducer = Provide[
            ApplicationContainer.infra.kafka_producer
        ],
        batch_size: int = 100,
    ):
        self._unit_of_work = unit_of_work
        self._kafka_producer = kafka_producer
        self._batch_size = batch_size

    async def __call__(self) -> None:
        async with self._unit_of_work() as uow:
            events = await uow.outbox.get_pending_events(limit=self._batch_size)

            if not events:
                return

        async with self._kafka_producer as kp:
            for event in events:
                async with self._unit_of_work() as uow:
                    await kp.send(
                        topic="student_system-order.events",
                        data=event.payload,
                    )

                    await uow.outbox.mark_as_sent(event.id)
                    await uow.commit()


async def outbox_worker(
    use_case: ProcessOutboxEventsUseCase,
    interval_seconds: float = 1.0,
    stop_event: asyncio.Event | None = None,
) -> None:
    logger.info("Outbox worker started")

    while True:
        try:
            await use_case()
        except asyncio.CancelledError:
            logger.info("Outbox worker cancelled")
            break
        except Exception as e:
            logger.exception("Error in outbox worker: %s", e)

        if stop_event and stop_event.is_set():
            logger.info("Outbox worker stopping")
            break

        try:
            await asyncio.sleep(interval_seconds)
        except asyncio.CancelledError:
            logger.info("Outbox worker sleep cancelled")
            break

    logger.info("Outbox worker stopped")
