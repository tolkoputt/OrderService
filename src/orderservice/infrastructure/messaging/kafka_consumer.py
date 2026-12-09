import logging

from aiokafka import AIOKafkaConsumer
from aiokafka.structs import ConsumerRecord, OffsetAndMetadata, TopicPartition

from orderservice.application.ports.messaging import KafkaMessage

logger = logging.getLogger(__name__)

SHIPPING_EVENTS_TOPIC = "student_system-shipment.events"


class KafkaConsumer:
    def __init__(self, kafka_consumer: AIOKafkaConsumer) -> None:
        self._kafka_consumer = kafka_consumer
        self._started = False

    async def start(self) -> None:
        if not self._started:
            logger.info("Starting Kafka consumer")
            try:
                await self._kafka_consumer.start()
            except Exception:
                logger.exception("Could not start Kafka consumer")
                raise
            else:
                self._started = True
                topics = sorted(self._kafka_consumer.subscription() or ())
                partitions = sorted(
                    str(partition) for partition in self._kafka_consumer.assignment()
                )
                logger.info(
                    "Kafka consumer connected and subscribed topics=%s "
                    "assigned_partitions=%s",
                    topics,
                    partitions,
                )

    async def stop(self) -> None:
        if self._started:
            logger.info("Stopping Kafka consumer")
            try:
                await self._kafka_consumer.stop()
            except Exception:
                logger.exception("Could not stop Kafka consumer")
                raise
            else:
                self._started = False
                logger.info("Kafka consumer stopped")

    async def getone(self) -> KafkaMessage:
        if not self._started:
            raise RuntimeError("Consumer not started")
        try:
            record: ConsumerRecord = await self._kafka_consumer.getone()
        except Exception:
            logger.exception("Could not receive a Kafka message")
            raise
        value_size = len(record.value) if record.value is not None else None
        logger.info(
            "Received Kafka message topic=%s partition=%d offset=%d value_bytes=%s",
            record.topic,
            record.partition,
            record.offset,
            value_size,
        )
        return KafkaMessage(
            topic=record.topic,
            partition=record.partition,
            offset=record.offset,
            value=record.value,
        )

    async def commit(self, message: KafkaMessage) -> None:
        if not self._started:
            raise RuntimeError("Consumer not started")

        topic_partition = TopicPartition(message.topic, message.partition)
        committed_offset = message.offset + 1
        logger.debug(
            "Committing Kafka offset topic=%s partition=%d offset=%d",
            message.topic,
            message.partition,
            committed_offset,
        )
        try:
            await self._kafka_consumer.commit(
                {topic_partition: OffsetAndMetadata(committed_offset, "")}
            )
        except Exception:
            logger.exception(
                "Could not commit Kafka offset topic=%s partition=%d offset=%d",
                message.topic,
                message.partition,
                committed_offset,
            )
            raise
        logger.info(
            "Committed Kafka offset topic=%s partition=%d offset=%d",
            message.topic,
            message.partition,
            committed_offset,
        )
