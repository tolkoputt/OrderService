from dependency_injector import containers, providers

from orderservice.application.container import UseCasesContainer
from orderservice.infrastructure.container import InfrastructureContainer


class ApplicationContainer(containers.DeclarativeContainer):
    wiring_config = containers.WiringConfiguration(
        packages=["orderservice.presentation.api.routes"],
    )

    config = providers.Configuration()

    infra = providers.Container(
        InfrastructureContainer,
        config=config,
    )

    use_cases = providers.Container(
        UseCasesContainer,
        infra=infra,
    )
