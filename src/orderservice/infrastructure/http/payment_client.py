import logging
from decimal import Decimal
from urllib.parse import urljoin
from uuid import UUID

import httpx

from orderservice.domain.exceptions import PaymentClientError
from orderservice.infrastructure.http.base_client import BaseClient

logger = logging.getLogger(__name__)


class HttpPaymentClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str, kube_url: str) -> None:
        self._client = BaseClient(client, api_key)
        self._kube_url = kube_url

    async def create(self, order_id: UUID, amount: Decimal, idemp_key: str):
        try:
            await self._client.request(
                "POST",
                "/api/payments",
                json={
                    "order_id": str(order_id),
                    "amount": str(amount),
                    "callback_url": urljoin(
                        f"{self._kube_url.rstrip('/')}/",
                        "api/orders/payment-callback",
                    ),
                    "idempotency_key": idemp_key,
                },
            )
            logger.info("Payment request accepted order_id=%s", order_id)
        except httpx.HTTPError as error:
            logger.exception("Payment service request failed order_id=%s", order_id)
            raise PaymentClientError("Payment service request failed") from error
        except ValueError as error:
            logger.exception(
                "Payment service returned invalid JSON order_id=%s", order_id
            )
            raise PaymentClientError("Payment service returned invalid JSON") from error
