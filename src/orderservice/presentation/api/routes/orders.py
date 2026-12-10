import logging
from typing import Annotated
from uuid import UUID

from dependency_injector.wiring import Provide, inject
from fastapi import APIRouter, Depends, HTTPException, Response, status

from orderservice.application.ports.payment_order import PaymentOrderHandler
from orderservice.application.use_cases.create_order import CreateOrderUseCase
from orderservice.application.use_cases.get_order import GetOrderUseCase
from orderservice.container import ApplicationContainer
from orderservice.domain.exceptions import (
    InvalidPaymentStatus,
    InvalidStatusTransitionError,
    ItemClientError,
    NotAvailableItem,
    OrderNotFound,
    PaymentClientError,
)
from orderservice.presentation.api.schemas import (
    OrderRequest,
    OrderResponse,
    PaymentCallbackRequest,
)

router = APIRouter(tags=["orders"])
logger = logging.getLogger(__name__)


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
        return OrderResponse(
            id=order.id,
            user_id=order.user_id,
            quantity=order.quantity,
            item_id=order.item_id,
            status=order.status,
            created_at=order.created_at,
            updated_at=order.updated_at,
        )
    except NotAvailableItem:
        raise HTTPException(status_code=400, detail="Not available item")
    except ItemClientError as error:
        logger.warning("Catalog request failed: %s", error)
        raise HTTPException(
            status_code=502, detail="Catalog service unavailable"
        ) from error
    except PaymentClientError as error:
        logger.warning("Payment request failed: %s", error)
        raise HTTPException(
            status_code=502, detail="Payment service unavailable"
        ) from error


@router.get("/api/orders/{order_id}", response_model=OrderResponse)
@inject
async def get_order(
    order_id: UUID,
    use_case: Annotated[
        GetOrderUseCase,
        Depends(Provide[ApplicationContainer.use_cases.get_order]),
    ],
) -> OrderResponse:
    try:
        order = await use_case(order_id=order_id)
        return OrderResponse(
            id=order.id,
            user_id=order.user_id,
            quantity=order.quantity,
            item_id=order.item_id,
            status=order.status,
            created_at=order.created_at,
            updated_at=order.updated_at,
        )
    except OrderNotFound:
        raise HTTPException(status_code=404, detail="Order not found")


@router.post("/api/orders/payment-callback", status_code=status.HTTP_200_OK)
@inject
async def payment_callback(
    data: PaymentCallbackRequest,
    use_case: Annotated[
        PaymentOrderHandler,
        Depends(Provide[ApplicationContainer.use_cases.payment_order]),
    ],
) -> Response:
    try:
        await use_case(
            order_id=data.order_id,
            payment_status=data.status,
            cancellation_reason=data.error_message,
        )
    except OrderNotFound as error:
        raise HTTPException(status_code=404, detail="Order not found") from error
    except InvalidPaymentStatus as error:
        raise HTTPException(status_code=400, detail="Invalid payment status") from error
    except InvalidStatusTransitionError as error:
        raise HTTPException(
            status_code=409, detail="Invalid order status transition"
        ) from error
    return Response(status_code=status.HTTP_200_OK)
