from collections.abc import Awaitable
from contextlib import asynccontextmanager
from typing import cast

from fastapi import FastAPI

from orderservice.container import ApplicationContainer
from orderservice.presentation.api.routes import orders
from orderservice.settings import Settings


def create_app() -> FastAPI:
    settings = Settings()  # pyright: ignore[reportCallIssue]

    container = ApplicationContainer()
    container.config.from_pydantic(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        await cast(Awaitable[None], container.init_resources())
        try:
            yield
        finally:
            await cast(Awaitable[None], container.shutdown_resources())

    app = FastAPI()
    app.state.container = container

    app.include_router(orders.router)

    return app
