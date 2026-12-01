from contextlib import AbstractAsyncContextManager
from typing import Protocol

from orderservice.application.ports.repositories import (
    OrderRepository,
)


class UnitOfWorkImplementation(Protocol):
    @property
    def orders(self) -> OrderRepository: ...

    async def commit(self) -> None: ...


class UnitOfWork(Protocol):
    def __call__(self) -> AbstractAsyncContextManager[UnitOfWorkImplementation]: ...
