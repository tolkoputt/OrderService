from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field

from orderservice.domain.entities.enums import OrderStatus


class OrderRequest(BaseModel):
    user_id: str
    quantity: int
    item_id: UUID
    idempotency_key: str


class OrderResponse(BaseModel):
    id: UUID
    user_id: str
    quantity: int
    item_id: UUID
    status: OrderStatus
    created_at: datetime
    updated_at: datetime


class PaymentCallbackRequest(BaseModel):
    payment_id: UUID
    order_id: UUID
    status: str
    amount: str
    error_message: str | None = Field(...)

    model_config = ConfigDict(extra="ignore")
