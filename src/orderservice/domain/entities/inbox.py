from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from orderservice.domain.entities.enums import InboxStatus


@dataclass
class InboxEvent:
    id: UUID
    topic: str
    partition: int
    offset: int
    payload: dict[str, Any]
    status: InboxStatus
    created_at: datetime
    processing_error: str | None
