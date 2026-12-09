import asyncio
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

from sqlalchemy.dialects import postgresql

from orderservice.domain.entities.enums import OrderStatus
from orderservice.infrastructure.persistence.repositories.notification_repository import (
    NotificationRepository,
)


def test_notification_insert_is_idempotent_by_stable_key() -> None:
    async def run() -> None:
        session = Mock()
        session.execute = AsyncMock()
        repository = NotificationRepository(session)

        await repository.enqueue(
            order_id=uuid4(),
            status=OrderStatus.NEW,
            message="created",
            idempotency_key="order:example:NEW",
        )

        sql = str(
            session.execute.await_args.args[0].compile(dialect=postgresql.dialect())
        )
        assert (
            "ON CONFLICT ON CONSTRAINT uq_order_notifications_idempotency_key "
            "DO NOTHING"
        ) in sql

    asyncio.run(run())


def test_pending_notifications_preserve_per_order_status_order() -> None:
    async def run() -> None:
        result = Mock()
        result.scalars.return_value.all.return_value = []
        session = Mock()
        session.execute = AsyncMock(return_value=result)

        await NotificationRepository(session).get_pending()

        sql = str(
            session.execute.await_args.args[0].compile(dialect=postgresql.dialect())
        )
        assert "NOT (EXISTS (SELECT" in sql
        assert "order_notifications_1.order_id = order_notifications.order_id" in sql

    asyncio.run(run())
