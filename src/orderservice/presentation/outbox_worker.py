import asyncio
import logging

from orderservice.application.use_cases.outbox import ProcessOutboxEventsUseCase

logger = logging.getLogger(__name__)


async def outbox_worker(
    use_case: ProcessOutboxEventsUseCase,
    interval_seconds: float = 1.0,
    stop_event: asyncio.Event | None = None,
) -> None:
    logger.info("Outbox worker started")

    while True:
        try:
            await use_case()
        except asyncio.CancelledError:
            logger.info("Outbox worker cancelled")
            break
        except Exception:
            logger.exception("Outbox worker iteration failed; it will retry")

        if stop_event and stop_event.is_set():
            logger.info("Outbox worker stopping")
            break

        try:
            await asyncio.sleep(interval_seconds)
        except asyncio.CancelledError:
            logger.info("Outbox worker sleep cancelled")
            break

    logger.info("Outbox worker stopped")
