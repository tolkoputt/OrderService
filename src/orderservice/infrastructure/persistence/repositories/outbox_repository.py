from datetime import UTC, datetime
from uuid import NAMESPACE_URL, UUID, uuid5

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

    async def enqueue_paid_event(self, order: Order) -> None:
        idemp_key = f"order.paid:{order.id}"
        event_id = uuid5(NAMESPACE_URL, idemp_key)
        stmt = (
            insert(OutBoxModel)
            .values(
                id=event_id,
                payload={
                    "event_type": "order.paid",
                    "order_id": str(order.id),
                    "item_id": str(order.item_id),
                    "quantity": order.quantity,
                    "idempotency_key": idemp_key,
                },
                status=OutBoxStatus.PENDING,
                created_at=datetime.now(UTC),
            )
            .on_conflict_do_nothing(index_elements=[OutBoxModel.id])
        )

        await self._session.execute(stmt)

    async def get_pending_events(self, limit: int = 100) -> list[OutBoxEvent]:
        stmt = (
            select(OutBoxModel)
            .where(OutBoxModel.status == OutBoxStatus.PENDING)
            .order_by(OutBoxModel.created_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
        )
        result = await self._session.execute(stmt)
        rows = result.scalars().all()
        return [self._construct(row) for row in rows]

    async def mark_as_sent(self, event_id: UUID) -> None:
        db_event = await self._session.get(OutBoxModel, event_id)

        if not db_event:
            raise ValueError(f"Event {event_id} not found")

        db_event.status = OutBoxStatus.SENT
