from contextlib import AbstractAsyncContextManager
from typing import Protocol

from orderservice.application.ports.repositories import (
    InboxRepository,
    NotificationRepository,
    OrderRepository,
    OutBoxRepository,
)


class UnitOfWorkImplementation(Protocol):
    @property
    def orders(self) -> OrderRepository: ...

    @property
    def outbox(self) -> OutBoxRepository: ...

    @property
    def inbox(self) -> InboxRepository: ...

    @property
    def notifications(self) -> NotificationRepository: ...

    async def commit(self) -> None: ...


class UnitOfWork(Protocol):
    def __call__(self) -> AbstractAsyncContextManager[UnitOfWorkImplementation]: ...
