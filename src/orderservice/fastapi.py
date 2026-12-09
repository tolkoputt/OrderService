import asyncio
import logging
from collections.abc import Awaitable
from contextlib import asynccontextmanager
from typing import cast

from fastapi import FastAPI

from orderservice.container import ApplicationContainer
from orderservice.presentation.api.routes import orders
from orderservice.presentation.inbox_worker import (
    inbox_worker,
    kafka_ingest_worker,
)
from orderservice.presentation.outbox_worker import outbox_worker
from orderservice.settings import Settings

logger = logging.getLogger(__name__)


def create_app() -> FastAPI:
    settings = Settings()  # pyright: ignore[reportCallIssue]

    container = ApplicationContainer()
    container.config.from_pydantic(settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        del _app
        worker_tasks: list[asyncio.Task[None]] = []
        try:
            await cast(Awaitable[None], container.init_resources())
            logger.info("Order service infrastructure initialized")
            worker_tasks = [
                asyncio.create_task(
                    outbox_worker(
                        use_case=container.process_outbox_events_use_case(),
                        interval_seconds=1.0,
                    ),
                    name="outbox_worker",
                ),
                asyncio.create_task(
                    kafka_ingest_worker(
                        use_case=container.store_kafka_message_use_case(),
                    ),
                    name="kafka_ingest_worker",
                ),
                asyncio.create_task(
                    inbox_worker(
                        use_case=container.process_inbox_events_use_case(),
                        interval_seconds=1.0,
                    ),
                    name="inbox_worker",
                ),
            ]
            yield
        finally:
            for worker_task in worker_tasks:
                worker_task.cancel()
            try:
                results = await asyncio.wait_for(
                    asyncio.gather(*worker_tasks, return_exceptions=True),
                    timeout=5.0,
                )
                for worker_task, result in zip(worker_tasks, results, strict=True):
                    if isinstance(result, Exception):
                        logger.error(
                            "Background worker failed name=%s",
                            worker_task.get_name(),
                            exc_info=(type(result), result, result.__traceback__),
                        )
            except TimeoutError:
                logger.error("Timed out while stopping background workers")
            finally:
                await cast(Awaitable[None], container.shutdown_resources())
                logger.info("Order service infrastructure shut down")

    app = FastAPI()
    app.state.container = container

    app.include_router(orders.router)

    return app
