import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

from orderservice.fastapi import create_app


def test_api_lifespan_starts_only_api_resources() -> None:
    db_engine = SimpleNamespace(
        init=AsyncMock(),
        shutdown=AsyncMock(),
    )
    http_client = SimpleNamespace(
        init=AsyncMock(),
        shutdown=AsyncMock(),
    )
    container = Mock()
    container.config.from_pydantic = Mock()
    container.infra.return_value = SimpleNamespace(
        db_engine=db_engine,
        http_client=http_client,
        kafka_producer=Mock(),
        kafka_consumer=Mock(),
    )

    with (
        patch("orderservice.fastapi.Settings", return_value=object()),
        patch("orderservice.fastapi.ApplicationContainer", return_value=container),
    ):
        app = create_app()

        async def run_lifespan() -> None:
            async with app.router.lifespan_context(app):
                await asyncio.sleep(0)

        asyncio.run(run_lifespan())

    db_engine.init.assert_awaited_once()
    http_client.init.assert_awaited_once()
    http_client.shutdown.assert_awaited_once()
    db_engine.shutdown.assert_awaited_once()
    container.init_resources.assert_not_called()
    container.process_outbox_events_use_case.assert_not_called()
    container.store_kafka_message_use_case.assert_not_called()
