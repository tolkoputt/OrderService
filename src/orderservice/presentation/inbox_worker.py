import asyncio
import logging
from typing import Protocol

from orderservice.application.ports.messaging import KafkaMessage
from orderservice.application.use_cases.inbox import ProcessInboxEventsUseCase

logger = logging.getLogger(__name__)


class KafkaIngestionWork(Protocol):
    async def receive(self) -> KafkaMessage: ...

    async def process(self, message: KafkaMessage) -> None: ...


async def _receive_or_stop(
    use_case: KafkaIngestionWork,
    stop_event: asyncio.Event | None,
) -> KafkaMessage | None:
    if stop_event is None:
        return await use_case.receive()

    receive_task = asyncio.create_task(use_case.receive())
    stop_task = asyncio.create_task(stop_event.wait())
    tasks = (receive_task, stop_task)
    try:
        done, _ = await asyncio.wait(
            tasks,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if stop_task in done:
            return None
        return receive_task.result()
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def kafka_ingest_worker(
    use_case: KafkaIngestionWork,
    stop_event: asyncio.Event | None = None,
) -> None:
    logger.info("Kafka inbox ingestion worker started")
    pending_message: KafkaMessage | None = None
    failure_count = 0

    while True:
        if stop_event and stop_event.is_set():
            logger.info("Kafka inbox ingestion worker stopping")
            break

        try:
            if pending_message is None:
                pending_message = await _receive_or_stop(use_case, stop_event)
                if pending_message is None:
                    break
            await use_case.process(pending_message)
            pending_message = None
            failure_count = 0
        except asyncio.CancelledError:
            logger.info("Kafka inbox ingestion worker cancelled")
            break
        except Exception:
            failure_count += 1
            if pending_message is None:
                logger.exception("Failed to receive Kafka message; retrying")
            else:
                logger.exception(
                    "Failed to persist Kafka message topic=%s partition=%d "
                    "offset=%d; retrying the same message",
                    pending_message.topic,
                    pending_message.partition,
                    pending_message.offset,
                )
            try:
                delay_seconds = min(2 ** min(failure_count - 1, 5), 30)
                if stop_event is None:
                    await asyncio.sleep(delay_seconds)
                else:
                    try:
                        await asyncio.wait_for(stop_event.wait(), timeout=delay_seconds)
                    except TimeoutError:
                        pass
            except asyncio.CancelledError:
                logger.info("Kafka inbox ingestion worker sleep cancelled")
                break

    logger.info("Kafka inbox ingestion worker stopped")


async def inbox_worker(
    use_case: ProcessInboxEventsUseCase,
    interval_seconds: float = 1.0,
    stop_event: asyncio.Event | None = None,
) -> None:
    logger.info("Inbox worker started")

    while True:
        try:
            await use_case()
        except asyncio.CancelledError:
            logger.info("Inbox worker cancelled")
            break
        except Exception:
            logger.exception("Inbox worker iteration failed; it will retry")

        if stop_event and stop_event.is_set():
            logger.info("Inbox worker stopping")
            break

        try:
            await asyncio.sleep(interval_seconds)
        except asyncio.CancelledError:
            logger.info("Inbox worker sleep cancelled")
            break

    logger.info("Inbox worker stopped")
