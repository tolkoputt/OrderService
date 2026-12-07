from decimal import Decimal
from uuid import UUID

import httpx
from fastapi import HTTPException

from orderservice.domain.exceptions import PaymentClientError
from orderservice.infrastructure.http.base_client import BaseClient


class HttpPaymentClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str, kube_url: str):
        self._client = BaseClient(client, api_key)
        self._kube_url = kube_url

    async def create(self, order_id: UUID, amount: Decimal, idemp_key: str):
        try:
            await self._client.request(
                "POST",
                "/api/notifications",
                json={
                    "order_id": str(order_id),
                    "amount": str(amount),
                    "callback_url": self._kube_url + "/api/orders/payment-callback",
                    "idempotency_key": idemp_key,
                },
            )
        except HTTPException as e:
            raise PaymentClientError(str(e))
