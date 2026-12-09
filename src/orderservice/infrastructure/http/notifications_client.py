import logging

import httpx

from orderservice.domain.exceptions import NotificationServiceError

logger = logging.getLogger(__name__)


class NotificationsClient:
    def __init__(self, client: httpx.AsyncClient, api_key: str) -> None:
        self._client = client
        self._api_key = api_key

    async def send_notification(
        self,
        message: str,
        reference_id: str,
        idempotency_key: str,
    ) -> None:
        try:
            response = await self._client.post(
                "/api/notifications",
                headers={"X-API-Key": self._api_key},
                json={
                    "message": message,
                    "reference_id": reference_id,
                    "idempotency_key": idempotency_key,
                },
            )
            response.raise_for_status()
        except httpx.HTTPStatusError as error:
            logger.warning(
                "Notifications Service returned HTTP %d for reference_id=%s",
                error.response.status_code,
                reference_id,
            )
            raise NotificationServiceError(
                f"Notifications Service returned HTTP {error.response.status_code}"
            ) from error
        except httpx.HTTPError as error:
            logger.warning(
                "Could not reach Notifications Service for reference_id=%s: %s",
                reference_id,
                error,
            )
            raise NotificationServiceError(
                "Could not reach Notifications Service"
            ) from error

        logger.info(
            "Notification accepted reference_id=%s idempotency_key=%s",
            reference_id,
            idempotency_key,
        )
