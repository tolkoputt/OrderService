from decimal import Decimal, InvalidOperation
from uuid import UUID

import httpx

from orderservice.domain.entities.item import Item
from orderservice.domain.exceptions import ItemClientError


class HttpItemClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str):
        self._client = client
        self._api_key = api_key

    async def _request(self, method: str, url: str, **kwargs) -> dict:
        try:
            response = await self._client.request(
                method, url, headers={"X-API-Key": self._api_key}, **kwargs
            )
            response.raise_for_status()
            return response.json()
        except httpx.HTTPError as e:
            raise ItemClientError(str(e)) from e

    async def get(self, item_id: UUID) -> Item:
        resp = await self._request("GET", f"/api/catalog/items/{item_id}")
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
