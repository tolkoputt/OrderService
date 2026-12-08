import asyncio
import json
import logging
from types import TracebackType
from typing import Any, Self

from aiokafka import AIOKafkaProducer

logger = logging.getLogger(__name__)


class KafkaProducer:
    def __init__(self, kafka_producer: AIOKafkaProducer) -> None:
        self._kafka_producer = kafka_producer
        self._started = False

    async def start(self) -> None:
        if not self._started:
            await self._kafka_producer.start()
            self._started = True
            logger.info("Kafka producer started")

    async def stop(self) -> None:
        if self._started:
            await self._kafka_producer.stop()
            self._started = False
            logger.info("Kafka producer stopped")

    async def __aenter__(self) -> Self:
        if not self._started:
            raise RuntimeError("Producer not started")
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: TracebackType | None,
    ) -> None:
        await self._kafka_producer.flush()

    async def send(
        self, topic: str, data: dict[str, Any], max_retries: int = 3
    ) -> None:
        if not self._started:
            raise RuntimeError("Producer not started")

        value = json.dumps(data, default=str).encode("utf-8")

        for attempt in range(max_retries):
            try:
                await self._kafka_producer.send(topic, value=value)
                return
            except Exception as e:
                if attempt == max_retries - 1:
                    logger.error(
                        "Failed to send to %s after %d attempts: %s",
                        topic,
                        max_retries,
                        e,
                    )
                    raise
                delay = 2**attempt
                logger.warning(
                    "Send to %s failed (attempt %d/%d): %s. Retry in %ds",
                    topic,
                    attempt + 1,
                    max_retries,
                    e,
                    delay,
                )
                await asyncio.sleep(delay)
