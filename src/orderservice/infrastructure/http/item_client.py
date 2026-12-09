import logging
from decimal import Decimal, InvalidOperation
from uuid import UUID

import httpx

from orderservice.domain.entities.item import Item
from orderservice.domain.exceptions import InvalidItemError, ItemClientError
from orderservice.infrastructure.http.base_client import BaseClient

logger = logging.getLogger(__name__)


class HttpItemClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str) -> None:
        self._client = BaseClient(client, api_key)

    async def get(self, item_id: UUID) -> Item | None:
        try:
            resp = await self._client.request("GET", f"/api/catalog/items/{item_id}")
        except httpx.HTTPStatusError as error:
            if error.response.status_code == 404:
                logger.info("Catalog item not found id=%s", item_id)
                return None
            logger.exception("Catalog request failed id=%s", item_id)
            raise ItemClientError("Catalog request failed") from error
        except httpx.HTTPError as error:
            logger.exception("Could not reach catalog service id=%s", item_id)
            raise ItemClientError("Could not reach catalog service") from error
        except ValueError as error:
            logger.exception("Catalog returned invalid JSON id=%s", item_id)
            raise ItemClientError("Catalog returned invalid JSON") from error

        if not isinstance(resp, dict):
            logger.error("Catalog response is not a JSON object id=%s", item_id)
            raise ItemClientError("Catalog response must be a JSON object")

        raw_id = resp.get("id")
        name = resp.get("name")
        price = resp.get("price")
        available_qty = resp.get("available_qty")

        if raw_id is None or name is None or price is None or available_qty is None:
            logger.error("Catalog response is missing item fields id=%s", item_id)
            raise ItemClientError("Missing required fields in item response")

        try:
            parsed_item_id = UUID(str(raw_id))
            parsed_price = Decimal(str(price))
            parsed_quantity = int(available_qty)
        except (InvalidOperation, TypeError, ValueError) as error:
            logger.exception("Catalog returned invalid item fields id=%s", item_id)
            raise ItemClientError("Catalog returned invalid item fields") from error

        try:
            return Item(
                id=parsed_item_id,
                name=str(name),
                price=parsed_price,
                available_qty=parsed_quantity,
            )
        except InvalidItemError as error:
            logger.exception("Catalog returned invalid item data id=%s", item_id)
            raise ItemClientError("Catalog returned invalid item data") from error
