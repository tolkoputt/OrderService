import asyncio
import json
from uuid import uuid4

import httpx
import pytest

from orderservice.domain.exceptions import NotificationServiceError
from orderservice.infrastructure.http.notifications_client import NotificationsClient


def test_notifications_client_sends_documented_request() -> None:
    async def run() -> None:
        request_details = {}

        def handler(request: httpx.Request) -> httpx.Response:
            request_details["method"] = request.method
            request_details["path"] = request.url.path
            request_details["api_key"] = request.headers["X-API-Key"]
            request_details["body"] = json.loads(request.read())
            return httpx.Response(201, json={"id": str(uuid4())})

        async with httpx.AsyncClient(
            base_url="https://notifications.test",
            transport=httpx.MockTransport(handler),
        ) as client:
            await NotificationsClient(client, "secret-token").send_notification(
                message="Ваш заказ создан",
                reference_id="order-123",
                idempotency_key="order:order-123:NEW",
            )

        assert request_details == {
            "method": "POST",
            "path": "/api/notifications",
            "api_key": "secret-token",
            "body": {
                "message": "Ваш заказ создан",
                "reference_id": "order-123",
                "idempotency_key": "order:order-123:NEW",
            },
        }

    asyncio.run(run())


def test_notifications_client_maps_service_error() -> None:
    async def run() -> None:
        async with httpx.AsyncClient(
            base_url="https://notifications.test",
            transport=httpx.MockTransport(
                lambda request: httpx.Response(503, request=request)
            ),
        ) as client:
            with pytest.raises(NotificationServiceError, match="HTTP 503"):
                await NotificationsClient(client, "secret-token").send_notification(
                    message="message",
                    reference_id="order-123",
                    idempotency_key="order:order-123:NEW",
                )

    asyncio.run(run())
