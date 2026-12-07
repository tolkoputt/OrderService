from decimal import Decimal, InvalidOperation
from uuid import UUID

import httpx
from fastapi import HTTPException

from orderservice.domain.entities.item import Item
from orderservice.domain.exceptions import ItemClientError
from orderservice.infrastructure.http.base_client import BaseClient


class HttpItemClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str):
        self._client = BaseClient(client, api_key)
        self._api_key = api_key

    async def get(self, item_id: UUID) -> Item:
        try:
            resp = await self._client.request("GET", f"/api/catalog/items/{item_id}")
        except HTTPException as e:
            raise ItemClientError(str(e))

        raw_id = resp.get("id")
        name = resp.get("name")
        price = resp.get("price")
        available_qty = resp.get("available_qty")

        if raw_id is None or name is None or price is None or available_qty is None:
            raise ItemClientError("Missing required fields in item response")

        def to_decimal(value: object) -> Decimal:
            try:
                return Decimal(str(value))
            except InvalidOperation as e:
                raise ItemClientError(f"Invalid decimal price: {value!r}") from e

        return Item(
            id=UUID(str(raw_id)) if not isinstance(raw_id, UUID) else raw_id,
            name=str(name),
            price=to_decimal(price),
            available_qty=int(available_qty),
        )
