from dataclasses import dataclass
from typing import Any, Protocol


@dataclass(frozen=True)
class KafkaMessage:
    topic: str
    partition: int
    offset: int
    value: bytes | None


class MessageConsumer(Protocol):
    async def getone(self) -> KafkaMessage: ...

    async def commit(self, message: KafkaMessage) -> None: ...


class MessageProducer(Protocol):
    async def send(
        self, topic: str, data: dict[str, Any], max_retries: int = 3
    ) -> None: ...


class NotificationSender(Protocol):
    async def send_notification(
        self,
        message: str,
        reference_id: str,
        idempotency_key: str,
    ) -> None: ...
