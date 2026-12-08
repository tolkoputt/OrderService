import asyncio
from collections.abc import Awaitable
from contextlib import asynccontextmanager
from typing import cast

from fastapi import FastAPI

from orderservice.container import ApplicationContainer
from orderservice.presentation.api.routes import orders
from orderservice.presentation.outbox_worker import outbox_worker
from orderservice.settings import Settings


def create_app() -> FastAPI:
    settings = Settings()  # pyright: ignore[reportCallIssue]

    container = ApplicationContainer()
    container.config.from_pydantic(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await cast(Awaitable[None], container.init_resources())
        worker_task = asyncio.create_task(
            outbox_worker(
                use_case=container.process_outbox_events_use_case(),
                interval_seconds=1.0,
            ),
            name="outbox_worker",
        )
        try:
            yield
        finally:
            worker_task.cancel()
            await asyncio.wait_for(worker_task, timeout=5.0)
            await cast(Awaitable[None], container.shutdown_resources())

    app = FastAPI()
    app.state.container = container

    app.include_router(orders.router)

    return app
