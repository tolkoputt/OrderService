from collections.abc import Awaitable, Callable
from typing import cast

from dependency_injector import containers, providers

from orderservice.application.container import UseCasesContainer
from orderservice.application.use_cases.inbox import (
    ProcessInboxEventsUseCase,
    StoreKafkaMessageUseCase,
)
from orderservice.application.use_cases.notifications import (
    ProcessPendingNotificationsUseCase,
)
from orderservice.application.use_cases.outbox import ProcessOutboxEventsUseCase
from orderservice.infrastructure.container import InfrastructureContainer


async def resolve_async_provider[T](provider: Callable[[], T]) -> T:
    return await cast(Awaitable[T], provider())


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
        topic=config.ORDER_EVENTS_TOPIC,
    )

    store_kafka_message_use_case = providers.Factory(
        StoreKafkaMessageUseCase,
        unit_of_work=infra.uow,
        kafka_consumer=infra.kafka_consumer,
    )

    process_inbox_events_use_case = providers.Factory(
        ProcessInboxEventsUseCase,
        unit_of_work=infra.uow,
    )

    process_pending_notifications_use_case = providers.Factory(
        ProcessPendingNotificationsUseCase,
        unit_of_work=infra.uow,
        notification_sender=infra.notification_sender,
    )
