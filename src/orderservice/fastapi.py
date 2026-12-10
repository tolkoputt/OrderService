import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from orderservice.container import ApplicationContainer, resolve_async_provider
from orderservice.presentation.api.routes import orders
from orderservice.settings import Settings

logger = logging.getLogger(__name__)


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
        infra = container.infra()
        initialized_resources = []
        try:
            for resource in (infra.db_engine, infra.http_client):
                await resolve_async_provider(resource.init)
                initialized_resources.append(resource)
            logger.info("Order service API infrastructure initialized")
            yield
        finally:
            for resource in reversed(initialized_resources):
                await resolve_async_provider(resource.shutdown)
            logger.info("Order service API infrastructure shut down")

    app = FastAPI(lifespan=lifespan)
    app.state.container = container
    app.add_exception_handler(
        RequestValidationError,
        request_validation_exception_handler,
    )

    app.include_router(orders.router)

    return app
