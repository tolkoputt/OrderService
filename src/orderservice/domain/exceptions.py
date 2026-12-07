class InvalidOrderError(ValueError):
    """Violation of the order invariant (invalid fields)"""


class InvalidStatusTransitionError(Exception):
    """Invalid order status transition."""


class NotAvailableItem(Exception):
    """Not available item"""


class ItemClientError(Exception):
    """Item client error"""


class PaymentClientError(Exception):
    """Item client error"""


class OrderNotFound(Exception):
    """Order not found"""
