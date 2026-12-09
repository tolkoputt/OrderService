class InvalidOrderError(ValueError):
    """Violation of the order invariant (invalid fields)"""


class InvalidStatusTransitionError(Exception):
    """Invalid order status transition."""


class NotAvailableItem(Exception):
    """Not available item"""


class ItemClientError(Exception):
    """Error communicating with or parsing the catalog service."""


class PaymentClientError(Exception):
    """Error communicating with or parsing the payment service."""


class OrderNotFound(Exception):
    """Order not found"""


class InvalidPaymentStatus(ValueError):
    """Unsupported payment status received in a callback."""


class InvalidItemError(ValueError):
    """Invalid item data violates catalog invariants."""


class NotificationServiceError(Exception):
    """Notification service rejected or could not receive a notification."""
