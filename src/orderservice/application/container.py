from dependency_injector import containers, providers

from orderservice.application.use_cases.create_order import CreateOrderUseCase
from orderservice.application.use_cases.get_order import GetOrderUseCase


class UseCasesContainer(containers.DeclarativeContainer):
    infra = providers.DependenciesContainer()

    create_order = providers.Factory(
        CreateOrderUseCase,
        uow=infra.uow,
        item_gateway=infra.item_gateway,
    )

    get_order = providers.Factory(GetOrderUseCase, uow=infra.uow)
