from orderservice.application.ports.repositories import NotificationRepository
from orderservice.domain.entities.enums import OrderStatus
from orderservice.domain.entities.order import Order

_STATUS_MESSAGES = {
    OrderStatus.NEW: "NEW: Ваш заказ создан и ожидает оплаты",
    OrderStatus.PAID: "PAID: Ваш заказ успешно оплачен и готов к отправке",
    OrderStatus.SHIPPED: "SHIPPED: Ваш заказ отправлен в доставку",
}


async def enqueue_order_status_notification(
    repository: NotificationRepository,
    order: Order,
    cancellation_reason: str | None = None,
) -> None:
    if order.status == OrderStatus.CANCELLED:
        reason = cancellation_reason.strip() if cancellation_reason else ""
        message = f"CANCELLED: Ваш заказ отменен. Причина: {reason or 'не указана'}"
    else:
        message = _STATUS_MESSAGES[order.status]

    await repository.enqueue(
        order_id=order.id,
        status=order.status,
        message=message,
        idempotency_key=f"order:{order.id}:{order.status.value}",
    )


def normalize_cancellation_reason(reason: object) -> str | None:
    if not isinstance(reason, str):
        return None
    normalized_reason = reason.strip()
    return normalized_reason or None
