from datetime import UTC, datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from orderservice.domain.entities.enums import InboxStatus
from orderservice.domain.entities.inbox import InboxEvent
from orderservice.infrastructure.persistence.models import InboxModel


class InboxRepository:
    def __init__(self, session: AsyncSession) -> None:
        self._session = session

    @staticmethod
    def _to_entity(model: InboxModel) -> InboxEvent:
        return InboxEvent(
            id=model.id,
            topic=model.topic,
            partition=model.partition,
            offset=model.offset,
            payload=model.payload,
            status=InboxStatus(model.status),
            created_at=model.created_at,
            processing_error=model.processing_error,
        )

    async def store_message(
        self,
        topic: str,
        partition: int,
        offset: int,
        payload: dict[str, Any],
    ) -> None:
        stmt = (
            insert(InboxModel)
            .values(
                id=uuid4(),
                topic=topic,
                partition=partition,
                offset=offset,
                payload=payload,
                status=InboxStatus.PENDING,
                created_at=datetime.now(UTC),
                processing_error=None,
            )
            .on_conflict_do_nothing(
                constraint="uq_inbox_kafka_offset",
            )
        )
        await self._session.execute(stmt)

    async def get_pending_events(self, limit: int = 100) -> list[InboxEvent]:
        stmt = (
            select(InboxModel)
            .where(InboxModel.status == InboxStatus.PENDING)
            .order_by(InboxModel.topic, InboxModel.partition, InboxModel.offset)
            .limit(limit)
        )
        result = await self._session.execute(stmt)
        return [self._to_entity(model) for model in result.scalars().all()]

    async def get_pending_event_for_update(self, event_id: UUID) -> InboxEvent | None:
        stmt = (
            select(InboxModel)
            .where(
                InboxModel.id == event_id,
                InboxModel.status == InboxStatus.PENDING,
            )
            .with_for_update()
        )
        result = await self._session.execute(stmt)
        model = result.scalar_one_or_none()
        return self._to_entity(model) if model else None

    async def mark_as_processed(self, event_id: UUID) -> None:
        db_event = await self._session.get(InboxModel, event_id)
        if not db_event:
            raise ValueError(f"Inbox event {event_id} not found")
        db_event.status = InboxStatus.PROCESSED
        db_event.processing_error = None

    async def mark_as_failed(self, event_id: UUID, error: str) -> None:
        db_event = await self._session.get(InboxModel, event_id)
        if not db_event:
            raise ValueError(f"Inbox event {event_id} not found")
        db_event.status = InboxStatus.FAILED
        db_event.processing_error = error
