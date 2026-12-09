from typing import Any

import httpx


class BaseClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str) -> None:
        self._client = client
        self._api_key = api_key

    async def request(self, method: str, url: str, **kwargs: Any) -> Any:
        response = await self._client.request(
            method, url, headers={"X-API-Key": self._api_key}, **kwargs
        )
        response.raise_for_status()
        if not response.content:
            return None
        return response.json()
