from collections.abc import AsyncIterator

import httpx
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer
from dependency_injector import containers, providers
from sqlalchemy import URL
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from orderservice.infrastructure.http.item_client import HttpItemClient
from orderservice.infrastructure.http.notifications_client import NotificationsClient
from orderservice.infrastructure.http.payment_client import HttpPaymentClient
from orderservice.infrastructure.messaging.kafka_consumer import (
    SHIPPING_EVENTS_TOPIC,
    KafkaConsumer,
)
from orderservice.infrastructure.messaging.kafka_producer import KafkaProducer
from orderservice.infrastructure.persistence.uow import UnitOfWork


async def _init_engine(
    username: str,
    password: str,
    host: str,
    port: int,
    database: str,
) -> AsyncIterator[AsyncEngine]:
    url = URL.create(
        drivername="postgresql+asyncpg",
        username=username,
        password=password,
        host=host,
        port=port,
        database=database,
    )
    engine = create_async_engine(url)
    try:
        yield engine
    finally:
        await engine.dispose()


async def _init_http_client(base_url: str) -> AsyncIterator[httpx.AsyncClient]:
    async with httpx.AsyncClient(base_url=base_url, timeout=10.0) as client:
        yield client


async def _init_kafka_producer(bootstrap_servers: str) -> AIOKafkaProducer:
    return AIOKafkaProducer(
        bootstrap_servers=bootstrap_servers,
        acks=1,
        max_batch_size=16384,
        linger_ms=10,
        compression_type="gzip",
    )


async def _init_kafka_consumer(bootstrap_servers: str) -> AIOKafkaConsumer:
    return AIOKafkaConsumer(
        SHIPPING_EVENTS_TOPIC,
        bootstrap_servers=bootstrap_servers,
        group_id="orderservice-shipping-events",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
    )


async def _kafka_producer_resource(kafka_producer: AIOKafkaProducer):
    producer = KafkaProducer(kafka_producer)
    await producer.start()
    try:
        yield producer
    finally:
        await producer.stop()


async def _kafka_consumer_resource(kafka_consumer: AIOKafkaConsumer):
    consumer = KafkaConsumer(kafka_consumer)
    await consumer.start()
    try:
        yield consumer
    finally:
        await consumer.stop()


class InfrastructureContainer(containers.DeclarativeContainer):
    config = providers.Configuration()

    db_engine = providers.Resource(
        _init_engine,
        username=config.POSTGRES_USERNAME,
        password=config.POSTGRES_PASSWORD,
        host=config.POSTGRES_HOST,
        port=config.POSTGRES_PORT.as_int(),
        database=config.POSTGRES_DATABASE_NAME,
    )

    session_factory = providers.Singleton(
        async_sessionmaker,
        bind=db_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    uow = providers.Factory(
        UnitOfWork,
        session_factory=session_factory,
    )

    http_client = providers.Resource(
        _init_http_client,
        base_url=config.EXTERNAL_API_URL,
    )

    item_gateway = providers.Factory(
        HttpItemClient,
        client=http_client,
        api_key=config.EXTERNAL_API_KEY,
    )

    payment_gateway = providers.Factory(
        HttpPaymentClient,
        client=http_client,
        api_key=config.EXTERNAL_API_KEY,
        kube_url=config.KUBE_URL,
    )

    notification_sender = providers.Factory(
        NotificationsClient,
        client=http_client,
        api_key=config.EXTERNAL_API_KEY,
    )

    init_producer = providers.Factory(
        _init_kafka_producer, bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS
    )

    kafka_producer = providers.Resource(
        _kafka_producer_resource,
        kafka_producer=init_producer,
    )

    init_consumer = providers.Factory(
        _init_kafka_consumer, bootstrap_servers=config.KAFKA_BOOTSTRAP_SERVERS
    )

    kafka_consumer = providers.Resource(
        _kafka_consumer_resource,
        kafka_consumer=init_consumer,
    )
