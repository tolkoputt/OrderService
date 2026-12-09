import asyncio
from decimal import Decimal
from uuid import uuid4

import httpx
import pytest

from orderservice.domain.exceptions import ItemClientError, PaymentClientError
from orderservice.infrastructure.http.item_client import HttpItemClient
from orderservice.infrastructure.http.payment_client import HttpPaymentClient


def test_item_client_treats_catalog_404_as_not_found() -> None:
    async def run() -> None:
        transport = httpx.MockTransport(
            lambda request: httpx.Response(404, request=request)
        )
        async with httpx.AsyncClient(
            transport=transport, base_url="https://catalog.test"
        ) as client:
            result = await HttpItemClient(client, "secret").get(uuid4())

        assert result is None

    asyncio.run(run())


def test_item_client_rejects_malformed_catalog_data() -> None:
    async def run() -> None:
        transport = httpx.MockTransport(
            lambda request: httpx.Response(
                200, json={"id": "not-a-uuid"}, request=request
            )
        )
        async with httpx.AsyncClient(
            transport=transport, base_url="https://catalog.test"
        ) as client:
            with pytest.raises(ItemClientError, match="Missing required fields"):
                await HttpItemClient(client, "secret").get(uuid4())

    asyncio.run(run())


def test_item_client_maps_catalog_server_errors() -> None:
    async def run() -> None:
        transport = httpx.MockTransport(
            lambda request: httpx.Response(503, request=request)
        )
        async with httpx.AsyncClient(
            transport=transport, base_url="https://catalog.test"
        ) as client:
            with pytest.raises(ItemClientError, match="Catalog request failed"):
                await HttpItemClient(client, "secret").get(uuid4())

    asyncio.run(run())


def test_payment_client_accepts_empty_success_response() -> None:
    async def run() -> None:
        transport = httpx.MockTransport(
            lambda request: httpx.Response(204, request=request)
        )
        async with httpx.AsyncClient(
            transport=transport, base_url="https://payments.test"
        ) as client:
            await HttpPaymentClient(client, "secret", "https://orders").create(
                order_id=uuid4(),
                amount=Decimal("1.00"),
                idemp_key="key",
            )

    asyncio.run(run())


def test_payment_client_maps_service_errors() -> None:
    async def run() -> None:
        transport = httpx.MockTransport(
            lambda request: httpx.Response(503, request=request)
        )
        async with httpx.AsyncClient(
            transport=transport, base_url="https://payments.test"
        ) as client:
            with pytest.raises(
                PaymentClientError, match="Payment service request failed"
            ):
                await HttpPaymentClient(client, "secret", "https://orders").create(
                    order_id=uuid4(),
                    amount=Decimal("1.00"),
                    idemp_key="key",
                )

    asyncio.run(run())
