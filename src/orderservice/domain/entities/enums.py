from enum import StrEnum


class OrderStatus(StrEnum):
    NEW = "NEW"
    PAID = "PAID"
    SHIPPED = "SHIPPED"
    CANCELLED = "CANCELLED"


class OutBoxStatus(StrEnum):
    PENDING = "PENDING"
    SENT = "SENT"
