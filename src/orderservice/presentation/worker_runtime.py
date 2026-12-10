import asyncio
import logging
import signal
import sys
from typing import Literal

from orderservice.container import ApplicationContainer, resolve_async_provider
from orderservice.presentation.inbox_worker import (
    inbox_worker,
    kafka_ingest_worker,
)
from orderservice.presentation.notification_worker import notification_worker
from orderservice.presentation.outbox_worker import outbox_worker
from orderservice.settings import Settings

WorkerRole = Literal["outbox", "consumer", "notifications"]
logger = logging.getLogger(__name__)


async def run_worker(role: WorkerRole) -> None:
    container = ApplicationContainer()
    container.config.from_pydantic(Settings())  # pyright: ignore[reportCallIssue]
    infra = container.infra()

    resources = {
        "outbox": (infra.db_engine, infra.kafka_producer),
        "consumer": (infra.db_engine, infra.kafka_consumer),
        "notifications": (infra.db_engine, infra.http_client),
    }[role]
    initialized_resources = []

    try:
        for resource in resources:
            await resolve_async_provider(resource.init)
            initialized_resources.append(resource)

        if role == "outbox":
            use_case = await resolve_async_provider(
                container.process_outbox_events_use_case
            )
            await outbox_worker(use_case, interval_seconds=1.0)
        elif role == "consumer":
            ingestion_use_case = await resolve_async_provider(
                container.store_kafka_message_use_case
            )
            inbox_use_case = await resolve_async_provider(
                container.process_inbox_events_use_case
            )
            await asyncio.gather(
                kafka_ingest_worker(ingestion_use_case),
                inbox_worker(inbox_use_case, interval_seconds=1.0),
            )
        else:
            use_case = await resolve_async_provider(
                container.process_pending_notifications_use_case
            )
            await notification_worker(use_case, interval_seconds=5.0)
    finally:
        for resource in reversed(initialized_resources):
            await resolve_async_provider(resource.shutdown)


def run_worker_process(role: WorkerRole) -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
        stream=sys.stdout,
    )
    logger.info("Starting standalone worker process role=%s", role)

    async def run_until_stopped() -> None:
        task = asyncio.create_task(run_worker(role))
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, task.cancel)
        try:
            await task
        except asyncio.CancelledError:
            logger.info("Worker process stopping role=%s", role)

    asyncio.run(run_until_stopped())
