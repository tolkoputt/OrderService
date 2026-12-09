import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
from aiokafka.errors import KafkaError
from aiokafka.structs import OffsetAndMetadata, TopicPartition

from orderservice.application.ports.messaging import KafkaMessage
from orderservice.infrastructure.messaging.kafka_consumer import KafkaConsumer
from orderservice.infrastructure.messaging.kafka_producer import KafkaProducer


def test_kafka_consumer_commits_next_offset_after_message() -> None:
    async def run() -> None:
        raw_message = SimpleNamespace(
            topic="shipping",
            partition=4,
            offset=51,
            value=b"{}",
        )
        client = Mock()
        client.start = AsyncMock()
        client.stop = AsyncMock()
        client.subscription = Mock(return_value={"shipping"})
        client.assignment = Mock(return_value=set())
        client.getone = AsyncMock(return_value=raw_message)
        client.commit = AsyncMock()
        consumer = KafkaConsumer(client)

        await consumer.start()
        message = await consumer.getone()
        await consumer.commit(message)

        assert message == KafkaMessage("shipping", 4, 51, b"{}")
        client.commit.assert_awaited_once_with(
            {TopicPartition("shipping", 4): OffsetAndMetadata(52, "")}
        )
        await consumer.stop()

    asyncio.run(run())


def test_kafka_consumer_logs_received_message_and_commit(caplog) -> None:
    caplog.set_level(logging.INFO)

    async def run() -> None:
        raw_message = SimpleNamespace(
            topic="shipping",
            partition=4,
            offset=51,
            value=b"{}",
        )
        client = Mock()
        client.start = AsyncMock()
        client.stop = AsyncMock()
        client.subscription = Mock(return_value={"shipping"})
        client.assignment = Mock(return_value=set())
        client.getone = AsyncMock(return_value=raw_message)
        client.commit = AsyncMock()
        consumer = KafkaConsumer(client)

        await consumer.start()
        message = await consumer.getone()
        await consumer.commit(message)

        assert "Kafka consumer connected and subscribed" in caplog.text
        assert "Received Kafka message topic=shipping partition=4 offset=51" in (
            caplog.text
        )
        assert "Committed Kafka offset topic=shipping partition=4 offset=52" in (
            caplog.text
        )

    asyncio.run(run())


def test_kafka_consumer_rejects_use_before_start() -> None:
    async def run() -> None:
        consumer = KafkaConsumer(Mock())
        with pytest.raises(RuntimeError, match="Consumer not started"):
            await consumer.getone()

    asyncio.run(run())


def test_kafka_producer_retries_kafka_errors() -> None:
    async def run() -> None:
        first_delivery = asyncio.get_running_loop().create_future()
        first_delivery.set_exception(KafkaError("temporarily unavailable"))
        confirmed_delivery = asyncio.get_running_loop().create_future()
        confirmed_delivery.set_result(
            SimpleNamespace(topic="orders", partition=1, offset=8)
        )
        client = Mock()
        client.start = AsyncMock()
        client.send = AsyncMock(side_effect=[first_delivery, confirmed_delivery])
        producer = KafkaProducer(client)
        await producer.start()

        with patch(
            "orderservice.infrastructure.messaging.kafka_producer.asyncio.sleep",
            new=AsyncMock(),
        ) as sleep:
            await producer.send("orders", {"event_type": "order.paid"})

        assert client.send.await_count == 2
        sleep.assert_awaited_once_with(1)

    asyncio.run(run())


def test_kafka_producer_waits_for_broker_ack_and_logs_metadata(caplog) -> None:
    caplog.set_level(logging.INFO)

    async def run() -> None:
        delivery = asyncio.get_running_loop().create_future()
        client = Mock()
        client.start = AsyncMock()
        client.send = AsyncMock(return_value=delivery)
        producer = KafkaProducer(client)
        await producer.start()

        send_task = asyncio.create_task(
            producer.send("orders", {"event_type": "order.paid"})
        )
        await asyncio.sleep(0)

        assert not send_task.done()
        assert "Kafka message acknowledged" not in caplog.text

        delivery.set_result(SimpleNamespace(topic="orders", partition=2, offset=9))
        await send_task

        assert "Kafka message acknowledged topic=orders partition=2 offset=9" in (
            caplog.text
        )

    asyncio.run(run())


def test_kafka_producer_surfaces_exhausted_retries() -> None:
    async def run() -> None:
        client = Mock()
        client.start = AsyncMock()
        client.send = AsyncMock(side_effect=KafkaError("offline"))
        producer = KafkaProducer(client)
        await producer.start()

        with (
            patch(
                "orderservice.infrastructure.messaging.kafka_producer.asyncio.sleep",
                new=AsyncMock(),
            ),
            pytest.raises(KafkaError, match="offline"),
        ):
            await producer.send("orders", {"event_type": "order.paid"}, max_retries=1)

    asyncio.run(run())
