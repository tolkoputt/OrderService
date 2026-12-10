import asyncio
from datetime import UTC, datetime
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from sqlalchemy.dialects import postgresql

from orderservice.domain.entities.enums import OrderStatus, OutBoxStatus
from orderservice.infrastructure.persistence.models import (
    InboxModel,
    OrderModel,
    OutBoxModel,
)
from orderservice.infrastructure.persistence.repositories.inbox_repository import (
    InboxRepository,
)
from orderservice.infrastructure.persistence.repositories.order_repository import (
    OrderRepository,
)
from orderservice.infrastructure.persistence.repositories.outbox_repository import (
    OutBoxRepository,
)
from tests.fakes import make_order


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


def test_order_insert_conflict_returns_existing_order_by_idempotency_key() -> None:
    async def run() -> None:
        order = make_order(OrderStatus.NEW)
        model = OrderModel(
            id=order.id,
            idemp_key="request-key",
            user_id=order.user_id,
            quantity=order.quantity,
            item_id=order.item_id,
            status=order.status.value,
            created_at=order.created_at,
            updated_at=order.updated_at,
        )
        insert_result = Mock()
        insert_result.scalar_one_or_none.return_value = None
        lookup_result = Mock()
        lookup_result.scalar_one_or_none.return_value = model
        session = Mock()
        session.execute = AsyncMock(side_effect=[insert_result, lookup_result])

        result = await OrderRepository(session).create(order, "request-key")

        insert_statement = session.execute.await_args_list[0].args[0]
        sql = str(insert_statement.compile(dialect=postgresql.dialect()))
        assert "ON CONFLICT ON CONSTRAINT uq_orders_idemp_key DO NOTHING" in sql
        assert result.id == order.id

    asyncio.run(run())


def test_outbox_pending_query_skips_rows_locked_by_other_workers() -> None:
    async def run() -> None:
        result = Mock()
        result.scalars.return_value.all.return_value = []
        session = Mock()
        session.execute = AsyncMock(return_value=result)

        await OutBoxRepository(session).get_pending_events(limit=20)

        statement = session.execute.await_args.args[0]
        sql = str(statement.compile(dialect=postgresql.dialect()))
        assert "FOR UPDATE SKIP LOCKED" in sql

    asyncio.run(run())


def test_outbox_paid_event_uses_deterministic_idempotency_key() -> None:
    async def run() -> None:
        order = make_order(OrderStatus.PAID)
        session = Mock()
        session.execute = AsyncMock()
        repository = OutBoxRepository(session)

        await repository.enqueue_paid_event(order)
        await repository.enqueue_paid_event(order)

        first = (
            session.execute.await_args_list[0]
            .args[0]
            .compile(dialect=postgresql.dialect())
        )
        second = (
            session.execute.await_args_list[1]
            .args[0]
            .compile(dialect=postgresql.dialect())
        )
        assert first.params["id"] == second.params["id"]
        assert first.params["payload"] == second.params["payload"]
        assert first.params["payload"]["idempotency_key"] == f"order.paid:{order.id}"

    asyncio.run(run())
