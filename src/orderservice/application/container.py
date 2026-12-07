from dependency_injector import containers, providers

from orderservice.application.use_cases.create_order import CreateOrderUseCase
from orderservice.application.use_cases.get_order import GetOrderUseCase
from orderservice.application.use_cases.payment_order import PaymentOrderUseCase


class UseCasesContainer(containers.DeclarativeContainer):
    infra = providers.DependenciesContainer()

    create_order = providers.Factory(
        CreateOrderUseCase,
        uow=infra.uow,
        item_gateway=infra.item_gateway,
        payment_gateway=infra.payment_gateway,
    )

    get_order = providers.Factory(GetOrderUseCase, uow=infra.uow)

    payment_order = providers.Factory(PaymentOrderUseCase, uow=infra.uow)
