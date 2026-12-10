import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from orderservice.presentation.worker_runtime import run_worker


def test_outbox_worker_initializes_only_its_resources() -> None:
    db_engine = SimpleNamespace(init=AsyncMock(), shutdown=AsyncMock())
    producer = SimpleNamespace(init=AsyncMock(), shutdown=AsyncMock())
    consumer = SimpleNamespace(init=AsyncMock(), shutdown=AsyncMock())
    http_client = SimpleNamespace(init=AsyncMock(), shutdown=AsyncMock())
    container = Mock()
    container.config.from_pydantic = Mock()
    container.infra.return_value = SimpleNamespace(
        db_engine=db_engine,
        kafka_producer=producer,
        kafka_consumer=consumer,
        http_client=http_client,
    )
    container.process_outbox_events_use_case = AsyncMock(return_value=object())

    with (
        patch(
            "orderservice.presentation.worker_runtime.Settings", return_value=object()
        ),
        patch(
            "orderservice.presentation.worker_runtime.ApplicationContainer",
            return_value=container,
        ),
        patch(
            "orderservice.presentation.worker_runtime.outbox_worker",
            new=AsyncMock(),
        ) as outbox_worker_mock,
    ):
        asyncio.run(run_worker("outbox"))

    db_engine.init.assert_awaited_once()
    producer.init.assert_awaited_once()
    producer.shutdown.assert_awaited_once()
    db_engine.shutdown.assert_awaited_once()
    consumer.init.assert_not_awaited()
    http_client.init.assert_not_awaited()
    outbox_worker_mock.assert_awaited_once()
