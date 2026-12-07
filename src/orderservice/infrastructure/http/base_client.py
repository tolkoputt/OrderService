import httpx


class BaseClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str):
        self._client = client
        self._api_key = api_key

    async def request(self, method: str, url: str, **kwargs) -> dict:
        response = await self._client.request(
            method, url, headers={"X-API-Key": self._api_key}, **kwargs
        )
        response.raise_for_status()
        return response.json()
