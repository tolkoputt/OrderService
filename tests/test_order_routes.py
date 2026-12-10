import asyncio
from uuid import UUID

import httpx
from dependency_injector import providers
from fastapi import FastAPI

from orderservice.container import ApplicationContainer
from orderservice.domain.entities.enums import OrderStatus
from orderservice.domain.entities.order import Order
from orderservice.presentation.api.routes import orders
from tests.fakes import make_order


def test_get_order_route_injects_use_case() -> None:
    order = make_order(OrderStatus.NEW)

    class FakeGetOrderUseCase:
        async def __call__(self, *, order_id: UUID) -> Order:
            assert order_id == order.id
            return order

    container = ApplicationContainer()
    container.use_cases.get_order.override(providers.Object(FakeGetOrderUseCase()))
    container.wire(packages=["orderservice.presentation.api.routes"])

    app = FastAPI()
    app.include_router(orders.router)

    async def get_order_response() -> httpx.Response:
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.get(f"/api/orders/{order.id}")

    try:
        response = asyncio.run(get_order_response())
    finally:
        container.unwire()

    assert response.status_code == 200
    assert response.json()["id"] == str(order.id)
