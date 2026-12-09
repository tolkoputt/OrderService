import logging

from orderservice.application.ports.messaging import NotificationSender
from orderservice.application.ports.uow import UnitOfWork
from orderservice.domain.exceptions import NotificationServiceError

logger = logging.getLogger(__name__)


class ProcessPendingNotificationsUseCase:
    def __init__(
        self,
        unit_of_work: UnitOfWork,
        notification_sender: NotificationSender,
        batch_size: int = 100,
    ) -> None:
        self._unit_of_work = unit_of_work
        self._notification_sender = notification_sender
        self._batch_size = batch_size

    async def __call__(self) -> None:
        async with self._unit_of_work() as uow:
            notifications = await uow.notifications.get_pending(limit=self._batch_size)

        for pending_notification in notifications:
            async with self._unit_of_work() as uow:
                notification = await uow.notifications.get_pending_for_update(
                    pending_notification.id
                )
                if notification is None:
                    continue

                try:
                    await self._notification_sender.send_notification(
                        message=notification.message,
                        reference_id=str(notification.order_id),
                        idempotency_key=notification.idempotency_key,
                    )
                except NotificationServiceError as error:
                    next_attempt = notification.attempt_count + 1
                    await uow.notifications.record_failure(notification.id, str(error))
                    await uow.commit()
                    logger.error(
                        "Notification delivery failed id=%s order_id=%s "
                        "status=%s attempt=%d; it will be retried",
                        notification.id,
                        notification.order_id,
                        notification.status,
                        next_attempt,
                    )
                    continue

                await uow.notifications.mark_as_sent(notification.id)
                await uow.commit()
                logger.info(
                    "Notification delivered id=%s order_id=%s status=%s",
                    notification.id,
                    notification.order_id,
                    notification.status,
                )
