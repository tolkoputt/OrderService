import asyncio
import logging
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager
from typing import cast

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from orderservice.container import ApplicationContainer
from orderservice.presentation.api.routes import orders
from orderservice.presentation.inbox_worker import (
    inbox_worker,
    kafka_ingest_worker,
)
from orderservice.presentation.notification_worker import notification_worker
from orderservice.presentation.outbox_worker import outbox_worker
from orderservice.settings import Settings

logger = logging.getLogger(__name__)


async def _resolve_async_provider[T](provider: Callable[[], T]) -> T:
    return await cast(Awaitable[T], provider())


async def request_validation_exception_handler(
    request: Request,
    error: Exception,
) -> JSONResponse:
    if not isinstance(error, RequestValidationError):
        raise error

    issues = [
        {
            "location": ".".join(str(part) for part in item["loc"]),
            "message": item["msg"],
            "type": item["type"],
        }
        for item in error.errors()
    ]
    logger.warning(
        "Request validation failed method=%s path=%s issues=%s",
        request.method,
        request.url.path,
        issues,
    )
    return JSONResponse(
        status_code=422,
        content={"detail": jsonable_encoder(error.errors())},
    )


def create_app() -> FastAPI:
    settings = Settings()  # pyright: ignore[reportCallIssue]

    container = ApplicationContainer()
    container.config.from_pydantic(settings)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        del _app
        worker_tasks: list[asyncio.Task[None]] = []
        try:
            await _resolve_async_provider(container.init_resources)
            logger.info("Order service infrastructure initialized")
            outbox_use_case = await _resolve_async_provider(
                container.process_outbox_events_use_case
            )
            kafka_ingestion_use_case = await _resolve_async_provider(
                container.store_kafka_message_use_case
            )
            inbox_use_case = await _resolve_async_provider(
                container.process_inbox_events_use_case
            )
            notification_use_case = await _resolve_async_provider(
                container.process_pending_notifications_use_case
            )
            worker_tasks = [
                asyncio.create_task(
                    outbox_worker(
                        use_case=outbox_use_case,
                        interval_seconds=1.0,
                    ),
                    name="outbox_worker",
                ),
                asyncio.create_task(
                    kafka_ingest_worker(
                        use_case=kafka_ingestion_use_case,
                    ),
                    name="kafka_ingest_worker",
                ),
                asyncio.create_task(
                    inbox_worker(
                        use_case=inbox_use_case,
                        interval_seconds=1.0,
                    ),
                    name="inbox_worker",
                ),
                asyncio.create_task(
                    notification_worker(
                        use_case=notification_use_case,
                        interval_seconds=5.0,
                    ),
                    name="notification_worker",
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
                await _resolve_async_provider(container.shutdown_resources)
                logger.info("Order service infrastructure shut down")

    app = FastAPI(lifespan=lifespan)
    app.state.container = container
    app.add_exception_handler(
        RequestValidationError,
        request_validation_exception_handler,
    )

    app.include_router(orders.router)

    return app
