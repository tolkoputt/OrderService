from typing import Annotated
from uuid import UUID

from dependency_injector.wiring import Provide, inject
from fastapi import APIRouter, Depends, HTTPException, status

from orderservice.application.use_cases.create_order import CreateOrderUseCase
from orderservice.application.use_cases.get_order import GetOrderUseCase
from orderservice.container import ApplicationContainer
from orderservice.domain.exceptions import NotAvailableItem, OrderNotFound
from orderservice.presentation.api.schemas import (
    OrderRequest,
    OrderResponse,
)

router = APIRouter(tags=["orders"])


@router.post(
    "/api/orders", status_code=status.HTTP_201_CREATED, response_model=OrderResponse
)
@inject
async def create_order(
    data: OrderRequest,
    use_case: Annotated[
        CreateOrderUseCase,
        Depends(Provide[ApplicationContainer.use_cases.create_order]),
    ],
) -> OrderResponse:
    try:
        order = await use_case(
            user_id=data.user_id,
            quantity=data.quantity,
            item_id=data.item_id,
            idempotency_key=data.idempotency_key,
        )
        return OrderResponse(*order)
    except NotAvailableItem:
        raise HTTPException(status_code=400, detail="Not available item")


@router.get("/api/orders/{order_id}", response_model=OrderResponse)
async def get_order(
    order_id: UUID,
    use_case: Annotated[
        GetOrderUseCase,
        Depends(Provide[ApplicationContainer.use_cases.get_order]),
    ],
) -> OrderResponse:
    try:
        order = await use_case(order_id=order_id)
        return OrderResponse(*order)
    except OrderNotFound:
        raise HTTPException(status_code=404, detail="Order not found")
