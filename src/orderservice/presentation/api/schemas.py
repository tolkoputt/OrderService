from uuid import UUID

from pydantic import BaseModel


class OrderRequest(BaseModel):
    user_id: str
    quantity: int
    item_id: UUID
    idempotency_key: UUID


class OrderResponse(BaseModel): ...
