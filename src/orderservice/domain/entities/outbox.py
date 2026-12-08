from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from orderservice.domain.entities.enums import OutBoxStatus


@dataclass
class OutBoxEvent:
    id: UUID
    payload: dict
    status: OutBoxStatus
    created_at: datetime
