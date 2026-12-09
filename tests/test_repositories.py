import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from sqlalchemy.dialects import postgresql

from orderservice.domain.entities.enums import OutBoxStatus
from orderservice.infrastructure.persistence.models import InboxModel, OutBoxModel
from orderservice.infrastructure.persistence.repositories.inbox_repository import (
    InboxRepository,
)
from orderservice.infrastructure.persistence.repositories.outbox_repository import (
    OutBoxRepository,
)


def test_inbox_insert_uses_unique_kafka_offset_for_idempotency() -> None:
    async def run() -> None:
        session = Mock()
        session.execute = AsyncMock()
        repository = InboxRepository(session)

        await repository.store_message(
            topic="shipping",
            partition=3,
            offset=128,
            payload={"event_type": "order.shipped", "order_id": str(uuid4())},
        )

        statement = session.execute.await_args.args[0]
        sql = str(statement.compile(dialect=postgresql.dialect()))
        assert "ON CONFLICT ON CONSTRAINT uq_inbox_kafka_offset DO NOTHING" in sql

    asyncio.run(run())


def test_inbox_repository_reconstructs_failure_state() -> None:
    model = InboxModel(
        id=uuid4(),
        topic="shipping",
        partition=0,
        offset=8,
        payload={"event_type": "unknown"},
        status="FAILED",
        created_at=datetime.now(UTC),
        processing_error="unsupported event type",
    )

    event = InboxRepository._to_entity(model)

    assert event.status.value == "FAILED"
    assert event.processing_error == "unsupported event type"


def test_outbox_repository_maps_orm_entities_to_domain_events() -> None:
    async def run() -> None:
        model = OutBoxModel(
            id=uuid4(),
            payload={"event_type": "order.paid"},
            status="PENDING",
            created_at=datetime.now(UTC),
        )
        result = Mock()
        result.scalars.return_value.all.return_value = [model]
        session = Mock()
        session.execute = AsyncMock(return_value=result)

        events = await OutBoxRepository(session).get_pending_events()

        assert len(events) == 1
        assert events[0].id == model.id
        assert events[0].status == OutBoxStatus.PENDING

    asyncio.run(run())
