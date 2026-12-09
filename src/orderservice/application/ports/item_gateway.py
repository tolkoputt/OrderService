from typing import Protocol
from uuid import UUID

from orderservice.domain.entities.item import Item


class ItemGateway(Protocol):
    async def get(
        self,
        item_id: UUID,
    ) -> Item | None: ...
