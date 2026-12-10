"""Consumer: validate, store idempotently, evaluate alert rules, ack / retry / dead-letter."""

import asyncio
import logging
import random
import time
from collections.abc import Awaitable, Callable

import aio_pika
import httpx
from aio_pika.abc import AbstractIncomingMessage, AbstractRobustConnection
from pydantic import ValidationError
from sqlalchemy.exc import DBAPIError, InterfaceError, OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from logstream.core.config import Settings
from logstream.core.rules import AlertEvaluator
from logstream.core.schemas import QueueMessage
from logstream.db.repositories import AlertRepo, LogRepository
from logstream.db.session import create_engine, create_session_factory
from logstream.messaging import declare_topology
from logstream.worker.metrics import (
    ALERTS_FIRED,
    EVENTS_PROCESSED,
    FAILURES,
    PROCESS_SECONDS,
)
from logstream.worker.webhook import WebhookDelivery

log = logging.getLogger(__name__)


def is_transient(exc: BaseException) -> bool:
    """Errors worth retrying: connectivity and timeouts. Everything else is a poison message."""
    if isinstance(exc, OperationalError | InterfaceError | OSError | TimeoutError):
        return True
    return isinstance(exc, DBAPIError) and exc.connection_invalidated


class TransientExhaustedError(Exception):
    pass


async def retry_transient[T](
    op: Callable[[], Awaitable[T]], *, attempts: int, base_delay: float
) -> T:
    last: BaseException | None = None
    for attempt in range(1, attempts + 1):
        try:
            return await op()
        except Exception as exc:
            if not is_transient(exc):
                raise
            last = exc
            log.warning("transient failure", extra={"attempt": attempt, "error": repr(exc)[:300]})
            if attempt < attempts:
                delay = base_delay * 2 ** (attempt - 1)
                await asyncio.sleep(delay + random.uniform(0, delay / 4))  # noqa: S311
    raise TransientExhaustedError from last


class Worker:
    def __init__(
        self,
        settings: Settings,
        engine: AsyncEngine | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._settings = settings
        self._engine = engine or create_engine(settings.database_url)
        self._factory: async_sessionmaker[AsyncSession] = create_session_factory(self._engine)
        self._http = http_client or httpx.AsyncClient(follow_redirects=False)
        self._alerts = AlertRepo(self._factory)
        self._evaluator = AlertEvaluator(self._alerts)
        self._delivery = WebhookDelivery(settings, self._http, self._alerts)
        self._connection: AbstractRobustConnection | None = None
        self._consumer: tuple[object, str] | None = None
        self._inflight: set[asyncio.Task[None]] = set()
        self._webhooks: set[asyncio.Task[bool]] = set()

    async def start(self) -> None:
        self._connection = await aio_pika.connect_robust(self._settings.amqp_url)
        channel = await self._connection.channel()
        await channel.set_qos(prefetch_count=self._settings.worker_prefetch)
        _, queue, _ = await declare_topology(channel, self._settings)
        tag = await queue.consume(self._on_message, no_ack=False)
        self._consumer = (queue, tag)
        log.info("worker consuming", extra={"queue": self._settings.queue_name})

    async def stop(self) -> None:
        """Stop consuming, let in-flight messages and webhooks finish, then close."""
        if self._consumer is not None:
            queue, tag = self._consumer
            await queue.cancel(tag)  # type: ignore[attr-defined]
            self._consumer = None
        if self._inflight:
            await asyncio.gather(*self._inflight, return_exceptions=True)
        if self._webhooks:
            await asyncio.gather(*self._webhooks, return_exceptions=True)
        if self._connection is not None:
            await self._connection.close()
        await self._http.aclose()
        await self._engine.dispose()
        log.info("worker stopped")

    async def _on_message(self, message: AbstractIncomingMessage) -> None:
        task = asyncio.current_task()
        if task is not None:
            self._inflight.add(task)
        try:
            await self.handle(message)
        finally:
            if task is not None:
                self._inflight.discard(task)

    async def handle(self, message: AbstractIncomingMessage) -> None:
        started = time.perf_counter()
        try:
            msg = QueueMessage.model_validate_json(message.body)
        except ValidationError:
            log.warning("invalid message, dead-lettering", extra={"message_id": message.message_id})
            FAILURES.labels("invalid").inc()
            await message.reject(requeue=False)
            return

        try:
            stored = await retry_transient(
                lambda: self._store(msg),
                attempts=self._settings.worker_max_attempts,
                base_delay=self._settings.worker_retry_base_delay,
            )
        except TransientExhaustedError:
            FAILURES.labels("transient_exhausted").inc()
            log.error("giving up for now, requeueing", extra={"event_id": str(msg.event.event_id)})
            await asyncio.sleep(self._settings.worker_requeue_delay)
            await message.nack(requeue=True)
            return
        except Exception:
            FAILURES.labels("permanent").inc()
            log.exception(
                "permanent failure, dead-lettering", extra={"event_id": str(msg.event.event_id)}
            )
            await message.reject(requeue=False)
            return

        # The event is stored: acknowledge now. Alerting problems must not cause redelivery.
        await message.ack()
        EVENTS_PROCESSED.labels("stored" if stored else "duplicate").inc()
        PROCESS_SECONDS.observe(time.perf_counter() - started)
        try:
            await self._evaluate(msg)
        except Exception:
            FAILURES.labels("alert_evaluation").inc()
            log.exception("alert evaluation failed", extra={"event_id": str(msg.event.event_id)})

    async def _store(self, msg: QueueMessage) -> bool:
        async with self._factory() as session, session.begin():
            return await LogRepository(session).insert_ignore_duplicate(msg)

    async def _evaluate(self, msg: QueueMessage) -> None:
        fired = await retry_transient(
            lambda: self._evaluator.evaluate(msg.service_id, msg.event.level.no),
            attempts=self._settings.worker_max_attempts,
            base_delay=self._settings.worker_retry_base_delay,
        )
        for alert in fired:
            ALERTS_FIRED.labels(alert.rule.name).inc()
            log.info("alert fired", extra={"alert_id": str(alert.id), "rule": alert.rule.name})
            task = asyncio.create_task(self._delivery.deliver(alert))
            self._webhooks.add(task)
            task.add_done_callback(self._webhooks.discard)
