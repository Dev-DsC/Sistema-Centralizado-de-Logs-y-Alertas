import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from uuid import UUID, uuid4

import aio_pika
import httpx
from fastapi import FastAPI
from sqlalchemy.ext.asyncio import AsyncEngine

from logstream.api.app import create_app
from logstream.core.config import Settings
from logstream.core.levels import Level
from logstream.core.schemas import LogEventIn, QueueMessage
from logstream.messaging import PublishError
from logstream.worker.processor import Worker
from tests.integration.conftest import ADMIN_TOKEN, count_rows, event, wait_for

MakeService = Callable[[str], Awaitable[tuple[UUID, dict[str, str]]]]


async def test_missing_or_bad_key_is_rejected(
    client: httpx.AsyncClient, make_service: MakeService
) -> None:
    await make_service("svc-a")
    assert (await client.post("/v1/logs", json=event())).status_code == 401
    bad = {"Authorization": "Bearer lsk_not-a-real-key"}
    resp = await client.post("/v1/logs", json=event(), headers=bad)
    assert resp.status_code == 401
    assert resp.headers["www-authenticate"] == "Bearer"
    assert (await client.post("/v1/logs/batch", json={"events": [event()]})).status_code == 401


async def test_revoked_key_is_rejected(
    client: httpx.AsyncClient, make_service: MakeService, admin: dict[str, str]
) -> None:
    service_id, headers = await make_service("svc-a")
    assert (await client.post("/v1/logs", json=event(), headers=headers)).status_code == 202
    resp = await client.post(f"/v1/admin/services/{service_id}/revoke", headers=admin)
    assert resp.status_code == 200
    assert (await client.post("/v1/logs", json=event(), headers=headers)).status_code == 401


async def test_service_key_cannot_use_admin_api(
    client: httpx.AsyncClient, make_service: MakeService
) -> None:
    _, headers = await make_service("svc-a")
    assert (await client.get("/v1/admin/services", headers=headers)).status_code == 401
    assert (await client.get("/v1/logs", headers=headers)).status_code == 401
    assert (await client.get("/v1/admin/services")).status_code == 401


async def test_event_flows_from_api_through_worker_to_postgres(
    client: httpx.AsyncClient,
    make_service: MakeService,
    admin: dict[str, str],
    worker: Worker,
) -> None:
    _, headers = await make_service("payments")
    eid = str(uuid4())
    resp = await client.post(
        "/v1/logs",
        json=event(
            event_id=eid,
            level="ERROR",
            message="card declined",
            trace_id="t-1",
            attributes={"order": 17},
        ),
        headers=headers,
    )
    assert resp.status_code == 202
    assert resp.json() == {"accepted": 1, "event_ids": [eid]}

    async def stored() -> bool:
        return bool((await client.get("/v1/logs", headers=admin)).json()["items"])

    await wait_for(stored)
    item = (await client.get("/v1/logs", headers=admin)).json()["items"][0]
    assert item["event_id"] == eid
    assert item["service"] == "payments"  # comes from the key
    assert item["level"] == "ERROR"
    assert item["attributes"] == {"order": 17}
    assert item["trace_id"] == "t-1"


async def test_payload_cannot_choose_the_service(
    client: httpx.AsyncClient, make_service: MakeService
) -> None:
    _, headers = await make_service("svc-a")
    resp = await client.post("/v1/logs", json=event(service="other"), headers=headers)
    assert resp.status_code == 422


async def test_batch_accepted_and_limits(
    client: httpx.AsyncClient,
    make_service: MakeService,
    admin: dict[str, str],
    worker: Worker,
    engine: AsyncEngine,
) -> None:
    _, headers = await make_service("svc-a")
    batch = {"events": [event(message=f"m{i}") for i in range(25)]}
    resp = await client.post("/v1/logs/batch", json=batch, headers=headers)
    assert resp.status_code == 202
    assert resp.json()["accepted"] == 25

    async def all_stored() -> bool:
        return await count_rows(engine, "log_events") == 25

    await wait_for(all_stored)

    too_many = {"events": [event() for _ in range(501)]}
    assert (await client.post("/v1/logs/batch", json=too_many, headers=headers)).status_code == 422
    assert (
        await client.post("/v1/logs/batch", json={"events": []}, headers=headers)
    ).status_code == 422


async def test_invalid_event_is_rejected(
    client: httpx.AsyncClient, make_service: MakeService
) -> None:
    _, headers = await make_service("svc-a")
    for bad in (
        event(level="LOUD"),
        event(timestamp="2026-01-01T00:00:00"),
        event(message=""),
        event(message="x" * 9000),
    ):
        assert (await client.post("/v1/logs", json=bad, headers=headers)).status_code == 422


async def test_body_size_limit(settings: Settings, engine: AsyncEngine) -> None:
    small = settings.model_copy(update={"max_body_bytes": 2048})
    application = create_app(small)
    async with application.router.lifespan_context(application):
        transport = httpx.ASGITransport(app=application)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            resp = await c.post("/v1/logs", content=b"x" * 5000)
            assert resp.status_code == 413
            ok = await c.post("/v1/logs", json=event())
            assert ok.status_code == 401  # reached the app, so only auth failed


async def test_duplicate_event_id_is_stored_once(
    client: httpx.AsyncClient,
    make_service: MakeService,
    worker: Worker,
    engine: AsyncEngine,
) -> None:
    _, headers = await make_service("svc-a")
    eid = str(uuid4())
    for _ in range(3):
        resp = await client.post("/v1/logs", json=event(event_id=eid), headers=headers)
        assert resp.status_code == 202
    marker = event(message="marker")
    await client.post("/v1/logs", json=marker, headers=headers)

    async def processed() -> bool:
        return await count_rows(engine, "log_events") >= 2

    await wait_for(processed)
    await asyncio.sleep(0.5)  # let any extra deliveries land
    assert await count_rows(engine, "log_events") == 2


async def test_poison_messages_end_up_in_the_dlq(
    settings: Settings, worker: Worker, engine: AsyncEngine
) -> None:
    conn = await aio_pika.connect_robust(settings.amqp_url)
    async with conn:
        channel = await conn.channel()
        exchange = await channel.get_exchange(settings.exchange_name)
        await exchange.publish(aio_pika.Message(b"this is not json"), routing_key="logs.error")
        await exchange.publish(
            aio_pika.Message(b'{"service_id": "nope", "event": {}}'), routing_key="logs.error"
        )
        dlq = await channel.declare_queue(settings.dlq_name, durable=True, passive=True)

        async def dead_lettered() -> bool:
            await dlq.declare()
            return (dlq.declaration_result.message_count or 0) == 2

        await wait_for(dead_lettered)
        queue = await channel.declare_queue(
            settings.queue_name,
            durable=True,
            arguments={
                "x-dead-letter-exchange": settings.dlx_name,
                "x-dead-letter-routing-key": "dead",
            },
        )
        assert queue.declaration_result.message_count == 0
    assert await count_rows(engine, "log_events") == 0


async def test_database_level_poison_goes_to_dlq(
    settings: Settings, worker: Worker, engine: AsyncEngine
) -> None:
    """A message that validates but that PostgreSQL refuses (unknown service) must not loop."""
    msg = QueueMessage(
        service_id=uuid4(),
        service_name="ghost",
        event=LogEventIn(timestamp=datetime.now(UTC), level=Level.INFO, message="orphan"),
    )
    conn = await aio_pika.connect_robust(settings.amqp_url)
    async with conn:
        channel = await conn.channel()
        exchange = await channel.get_exchange(settings.exchange_name)
        await exchange.publish(
            aio_pika.Message(msg.model_dump_json().encode()), routing_key="logs.info"
        )
        dlq = await channel.declare_queue(settings.dlq_name, durable=True, passive=True)

        async def dead_lettered() -> bool:
            await dlq.declare()
            return (dlq.declaration_result.message_count or 0) == 1

        await wait_for(dead_lettered)
    assert await count_rows(engine, "log_events") == 0


class DownPublisher:
    async def start(self) -> None: ...
    async def close(self) -> None: ...

    def is_ready(self) -> bool:
        return False

    async def publish(self, msg: QueueMessage) -> None:
        raise PublishError("broker down")


async def test_broker_down_returns_503_and_ready_reports_it(
    settings: Settings, engine: AsyncEngine
) -> None:
    application = create_app(settings, publisher=DownPublisher())
    async with application.router.lifespan_context(application):
        transport = httpx.ASGITransport(app=application)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
            admin = {"Authorization": f"Bearer {ADMIN_TOKEN}"}
            created = await c.post("/v1/admin/services", json={"name": "s"}, headers=admin)
            key = {"Authorization": f"Bearer {created.json()['api_key']}"}
            resp = await c.post("/v1/logs", json=event(), headers=key)
            assert resp.status_code == 503
            assert resp.headers["retry-after"] == "5"
            batch = await c.post("/v1/logs/batch", json={"events": [event()]}, headers=key)
            assert batch.status_code == 503
            ready = await c.get("/ready")
            assert ready.status_code == 503
            assert ready.json()["checks"] == {"database": "ok", "broker": "unavailable"}
            assert (await c.get("/health")).status_code == 200


async def test_ready_health_and_metrics(client: httpx.AsyncClient, app: FastAPI) -> None:
    assert (await client.get("/health")).json() == {"status": "ok"}
    ready = await client.get("/ready")
    assert ready.status_code == 200
    assert ready.json()["checks"] == {"database": "ok", "broker": "ok"}
    metrics = await client.get("/metrics")
    assert metrics.status_code == 200
    assert "logstream_api_publish_seconds" in metrics.text
    assert "logstream_api_events_rejected_total" in metrics.text


async def test_request_id_is_echoed_and_generated(client: httpx.AsyncClient) -> None:
    assert (await client.get("/health", headers={"X-Request-ID": "abc-123"})).headers[
        "x-request-id"
    ] == "abc-123"
    assert len((await client.get("/health")).headers["x-request-id"]) == 32
