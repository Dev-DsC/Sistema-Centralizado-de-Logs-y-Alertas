"""RabbitMQ topology and the publisher used by the API."""

import asyncio
import logging
from typing import Protocol

import aio_pika
from aio_pika import DeliveryMode, ExchangeType, Message
from aio_pika.abc import (
    AbstractChannel,
    AbstractExchange,
    AbstractQueue,
    AbstractRobustConnection,
)
from aiormq.exceptions import AMQPError

from logstream.core.config import Settings
from logstream.core.schemas import QueueMessage

log = logging.getLogger(__name__)

DEAD_ROUTING_KEY = "dead"


class PublishError(Exception):
    """The broker did not confirm the message."""


def routing_key_for(msg: QueueMessage) -> str:
    return f"logs.{msg.event.level.value.lower()}"


async def declare_topology(
    channel: AbstractChannel, settings: Settings
) -> tuple[AbstractExchange, AbstractQueue, AbstractQueue]:
    """Idempotently declare exchange, work queue and dead-letter queue (all durable)."""
    dlx = await channel.declare_exchange(settings.dlx_name, ExchangeType.DIRECT, durable=True)
    dlq = await channel.declare_queue(settings.dlq_name, durable=True)
    await dlq.bind(dlx, routing_key=DEAD_ROUTING_KEY)

    exchange = await channel.declare_exchange(
        settings.exchange_name, ExchangeType.TOPIC, durable=True
    )
    queue = await channel.declare_queue(
        settings.queue_name,
        durable=True,
        arguments={
            "x-dead-letter-exchange": settings.dlx_name,
            "x-dead-letter-routing-key": DEAD_ROUTING_KEY,
        },
    )
    await queue.bind(exchange, routing_key="logs.#")
    return exchange, queue, dlq


class Publisher(Protocol):
    async def start(self) -> None: ...
    async def close(self) -> None: ...
    def is_ready(self) -> bool: ...
    async def publish(self, msg: QueueMessage) -> None: ...


class AmqpPublisher:
    """One long-lived robust connection and channel, with publisher confirms."""

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._connection: AbstractRobustConnection | None = None
        self._channel: AbstractChannel | None = None
        self._exchange: AbstractExchange | None = None

    async def start(self, attempts: int = 15, delay: float = 2.0) -> None:
        for attempt in range(1, attempts + 1):
            try:
                self._connection = await aio_pika.connect_robust(self._settings.amqp_url)
                self._channel = await self._connection.channel(publisher_confirms=True)
                self._exchange, _, _ = await declare_topology(self._channel, self._settings)
                log.info("broker connected")
                return
            except (AMQPError, OSError) as exc:
                log.warning("broker not available", extra={"attempt": attempt, "error": str(exc)})
                if attempt == attempts:
                    raise
                await asyncio.sleep(delay)

    async def close(self) -> None:
        if self._connection is not None:
            await self._connection.close()

    def is_ready(self) -> bool:
        return (
            self._connection is not None
            and not self._connection.is_closed
            and self._channel is not None
            and not self._channel.is_closed
        )

    async def publish(self, msg: QueueMessage) -> None:
        if self._exchange is None or not self.is_ready():
            raise PublishError("broker connection is not available")
        message = Message(
            body=msg.model_dump_json().encode(),
            delivery_mode=DeliveryMode.PERSISTENT,
            content_type="application/json",
            message_id=str(msg.event.event_id),
        )
        try:
            await self._exchange.publish(
                message,
                routing_key=routing_key_for(msg),
                mandatory=True,
                timeout=self._settings.publish_timeout_seconds,
            )
        except (AMQPError, OSError, TimeoutError, aio_pika.exceptions.AMQPException) as exc:
            raise PublishError(str(exc) or exc.__class__.__name__) from exc
