import asyncio
import logging

from orderservice.application.use_cases.notifications import (
    ProcessPendingNotificationsUseCase,
)

logger = logging.getLogger(__name__)


async def notification_worker(
    use_case: ProcessPendingNotificationsUseCase,
    interval_seconds: float = 1.0,
    stop_event: asyncio.Event | None = None,
) -> None:
    logger.info("Notification worker started")

    while True:
        try:
            await use_case()
        except asyncio.CancelledError:
            logger.info("Notification worker cancelled")
            break
        except Exception:
            logger.exception("Notification worker iteration failed; it will retry")

        if stop_event and stop_event.is_set():
            logger.info("Notification worker stopping")
            break

        try:
            await asyncio.sleep(interval_seconds)
        except asyncio.CancelledError:
            logger.info("Notification worker sleep cancelled")
            break

    logger.info("Notification worker stopped")
