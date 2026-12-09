import asyncio
import json
import logging
from types import TracebackType
from typing import Any, Self

from aiokafka import AIOKafkaProducer
from aiokafka.errors import KafkaError

logger = logging.getLogger(__name__)


class KafkaProducer:
    def __init__(self, kafka_producer: AIOKafkaProducer) -> None:
        self._kafka_producer = kafka_producer
        self._started = False

    async def start(self) -> None:
        if not self._started:
            try:
                await self._kafka_producer.start()
            except KafkaError:
                logger.exception("Could not start Kafka producer")
                raise
            else:
                self._started = True
                logger.info("Kafka producer started")

    async def stop(self) -> None:
        if self._started:
            try:
                await self._kafka_producer.stop()
            except KafkaError:
                logger.exception("Could not stop Kafka producer")
                raise
            else:
                self._started = False
                logger.info("Kafka producer stopped")

    async def __aenter__(self) -> Self:
        if not self._started:
            raise RuntimeError("Producer not started")
        return self

    async def __aexit__(
        self,
        _exc_type: type[BaseException] | None,
        _exc_val: BaseException | None,
        _exc_tb: TracebackType | None,
    ) -> None:
        del _exc_type, _exc_val, _exc_tb
        await self._kafka_producer.flush()

    async def send(
        self, topic: str, data: dict[str, Any], max_retries: int = 3
    ) -> None:
        if not self._started:
            raise RuntimeError("Producer not started")
        if not topic:
            raise ValueError("Kafka topic must not be empty")
        if max_retries < 1:
            raise ValueError("max_retries must be at least 1")

        value = json.dumps(data, default=str).encode("utf-8")

        for attempt in range(max_retries):
            try:
                await self._kafka_producer.send(topic, value=value)
                logger.info("Published Kafka message topic=%s", topic)
                return
            except KafkaError as e:
                if attempt == max_retries - 1:
                    logger.exception(
                        "Failed to send to Kafka topic=%s after %d attempts",
                        topic,
                        max_retries,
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
