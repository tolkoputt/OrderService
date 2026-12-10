import asyncio
from unittest.mock import AsyncMock, Mock, patch

from orderservice.fastapi import create_app


def test_app_lifespan_initializes_resources_and_workers() -> None:
    container = Mock()
    container.init_resources = AsyncMock()
    container.shutdown_resources = AsyncMock()
    workers_started: list[str] = []

    async def fake_worker(*, use_case, **kwargs) -> None:
        del use_case, kwargs
        workers_started.append("started")
        await asyncio.Event().wait()

    with (
        patch("orderservice.fastapi.Settings", return_value=object()),
        patch("orderservice.fastapi.ApplicationContainer", return_value=container),
        patch("orderservice.fastapi.outbox_worker", fake_worker),
        patch("orderservice.fastapi.kafka_ingest_worker", fake_worker),
        patch("orderservice.fastapi.inbox_worker", fake_worker),
        patch("orderservice.fastapi.notification_worker", fake_worker),
    ):
        app = create_app()

        async def run_lifespan() -> None:
            async with app.router.lifespan_context(app):
                await asyncio.sleep(0)

        asyncio.run(run_lifespan())

    container.init_resources.assert_awaited_once()
    container.shutdown_resources.assert_awaited_once()
    assert len(workers_started) == 4
