from datetime import UTC, datetime
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from orderservice.domain.entities.enums import OutBoxStatus
from orderservice.domain.entities.order import Order
from orderservice.domain.entities.outbox import OutBoxEvent
from orderservice.infrastructure.persistence.models import OutBoxModel


class OutBoxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    def _construct(self, model: OutBoxModel) -> OutBoxEvent:
        return OutBoxEvent(
            id=model.id,
            payload=model.payload,
            status=OutBoxStatus(model.status),
            created_at=model.created_at,
        )

    async def send(self, order: Order) -> None:
        idemp_key = uuid4()
        stmt = (
            insert(OutBoxModel)
            .values(
                id=idemp_key,
                payload={
                    "event_type": "order.paid",
                    "order_id": str(order.id),
                    "item_id": str(order.item_id),
                    "quantity": order.quantity,
                    "idempotency_key": str(idemp_key),
                },
                status=OutBoxStatus.PENDING,
                created_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(index_elements=[OutBoxModel.id])
            .returning(OutBoxModel)
        )

        await self._session.execute(stmt)

    async def get_pending_events(self, limit: int = 100) -> list[OutBoxEvent]:
        stmt = (
            select(OutBoxModel)
            .where(OutBoxModel.status == OutBoxStatus.PENDING)
            .order_by(OutBoxModel.created_at)
            .limit(limit)
        )
        result = await self._session.execute(stmt)
        rows = result.scalars().all()
        return [self._construct(row) for row in rows]

    async def mark_as_sent(self, event_id: UUID) -> None:
        db_event = await self._session.get(OutBoxModel, event_id)

        if not db_event:
            raise ValueError(f"Event {event_id} not found")

        db_event.status = OutBoxStatus.SENT
