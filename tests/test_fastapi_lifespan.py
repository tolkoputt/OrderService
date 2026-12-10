import asyncio
from unittest.mock import AsyncMock, Mock, patch

from orderservice.fastapi import create_app


def test_app_lifespan_initializes_resources_and_workers() -> None:
    container = Mock()
    container.init_resources = AsyncMock()
    container.shutdown_resources = AsyncMock()
    use_cases = {
        "outbox": object(),
        "kafka_ingestion": object(),
        "inbox": object(),
        "notifications": object(),
    }
    container.process_outbox_events_use_case = AsyncMock(
        return_value=use_cases["outbox"]
    )
    container.store_kafka_message_use_case = AsyncMock(
        return_value=use_cases["kafka_ingestion"]
    )
    container.process_inbox_events_use_case = AsyncMock(return_value=use_cases["inbox"])
    container.process_pending_notifications_use_case = AsyncMock(
        return_value=use_cases["notifications"]
    )
    worker_use_cases: list[object] = []

    async def fake_worker(*, use_case, **kwargs) -> None:
        del kwargs
        worker_use_cases.append(use_case)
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
    assert set(worker_use_cases) == set(use_cases.values())
    container.process_outbox_events_use_case.assert_awaited_once()
    container.store_kafka_message_use_case.assert_awaited_once()
    container.process_inbox_events_use_case.assert_awaited_once()
    container.process_pending_notifications_use_case.assert_awaited_once()
