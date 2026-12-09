from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from orderservice.application.ports.uow import UnitOfWorkImplementation
from orderservice.infrastructure.persistence.repositories.inbox_repository import (
    InboxRepository,
)
from orderservice.infrastructure.persistence.repositories.notification_repository import (
    NotificationRepository,
)
from orderservice.infrastructure.persistence.repositories.order_repository import (
    OrderRepository,
)
from orderservice.infrastructure.persistence.repositories.outbox_repository import (
    OutBoxRepository,
)


class UnitOfWork:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    @asynccontextmanager
    async def __call__(self) -> AsyncGenerator[UnitOfWorkImplementation]:
        async with self._session_factory() as session:
            try:
                yield _UnitOfWorkImplementation(session)
                await session.rollback()
            except Exception:
                await session.rollback()
                raise


class _UnitOfWorkImplementation:
    def __init__(self, session: AsyncSession):
        self._session = session
        self._order_repo = OrderRepository(session)
        self._outbox_repo = OutBoxRepository(session)
        self._inbox_repo = InboxRepository(session)
        self._notification_repo = NotificationRepository(session)

    @property
    def orders(self) -> OrderRepository:
        return self._order_repo

    @property
    def outbox(self) -> OutBoxRepository:
        return self._outbox_repo

    @property
    def inbox(self) -> InboxRepository:
        return self._inbox_repo

    @property
    def notifications(self) -> NotificationRepository:
        return self._notification_repo

    async def commit(self) -> None:
        await self._session.commit()
