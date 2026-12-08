from dependency_injector import containers, providers

from orderservice.application.container import UseCasesContainer
from orderservice.infrastructure.container import InfrastructureContainer
from orderservice.presentation.outbox_worker import ProcessOutboxEventsUseCase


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

    process_outbox_events_use_case = providers.Factory(
        ProcessOutboxEventsUseCase,
        unit_of_work=infra.uow,
        kafka_producer=infra.kafka_producer,
    )
