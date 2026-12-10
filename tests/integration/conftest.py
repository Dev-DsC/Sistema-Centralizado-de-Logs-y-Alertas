"""Integration fixtures. They talk to real PostgreSQL and RabbitMQ.

Defaults match `docker compose up -d postgres rabbitmq`; override with TEST_* variables (CI does).
"""

import asyncio
import os
import socket
from collections.abc import AsyncIterator, Awaitable, Callable
from typing import Any
from uuid import UUID

import aio_pika
import asyncpg
import httpx
import pytest
import uvicorn
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from logstream.alert_sink import main as sink_main
from logstream.api.app import create_app
from logstream.core.config import Settings
from logstream.db.session import create_engine, create_session_factory
from logstream.messaging import declare_topology
from logstream.worker.processor import Worker

DB_NAME = "logstream_test"
DB_URL = os.environ.get(
    "TEST_DATABASE_URL", f"postgresql+asyncpg://logstream:logstream@localhost:5443/{DB_NAME}"
)
ADMIN_DB_DSN = os.environ.get(
    "TEST_ADMIN_DSN", "postgresql://logstream:logstream@localhost:5443/postgres"
)
AMQP_URL = os.environ.get("TEST_AMQP_URL", "amqp://logstream:logstream@localhost:5673/")
ADMIN_TOKEN = "test-admin-token-0123456789"


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        if "integration" in str(item.path):
            item.add_marker(pytest.mark.integration)


@pytest.fixture(scope="session")
def settings() -> Settings:
    return Settings(
        database_url=DB_URL,
        amqp_url=AMQP_URL,
        admin_token=ADMIN_TOKEN,
        exchange_name="logstream_test.events",
        queue_name="logstream_test.ingest",
        dlx_name="logstream_test.dlx",
        dlq_name="logstream_test.ingest.dlq",
        worker_retry_base_delay=0.01,
        webhook_retry_base_delay=0.01,
        webhook_timeout_seconds=2,
        publish_timeout_seconds=3,
    )


def alembic_config() -> Config:
    cfg = Config("alembic.ini")
    cfg.attributes["url"] = DB_URL
    return cfg


async def _recreate_database() -> None:
    conn = await asyncpg.connect(ADMIN_DB_DSN)
    try:
        await conn.execute(f"DROP DATABASE IF EXISTS {DB_NAME} WITH (FORCE)")
        await conn.execute(f"CREATE DATABASE {DB_NAME}")
    finally:
        await conn.close()


@pytest.fixture(scope="session", autouse=True)
def database() -> None:
    """Fresh database with the real Alembic migrations applied."""
    asyncio.run(_recreate_database())
    command.upgrade(alembic_config(), "head")


@pytest.fixture
async def engine(settings: Settings) -> AsyncIterator[AsyncEngine]:
    eng = create_engine(settings.database_url)
    async with eng.begin() as conn:
        await conn.execute(
            text("TRUNCATE alerts, alert_rules, log_events, services RESTART IDENTITY CASCADE")
        )
    yield eng
    await eng.dispose()


@pytest.fixture
def session_factory(engine: AsyncEngine) -> async_sessionmaker[AsyncSession]:
    return create_session_factory(engine)


@pytest.fixture(autouse=True)
async def clean_broker(settings: Settings) -> None:
    conn = await aio_pika.connect_robust(settings.amqp_url)
    async with conn:
        channel = await conn.channel()
        _, queue, dlq = await declare_topology(channel, settings)
        await queue.purge()
        await dlq.purge()


@pytest.fixture
async def app(settings: Settings, engine: AsyncEngine) -> AsyncIterator[FastAPI]:
    application = create_app(settings)
    async with application.router.lifespan_context(application):
        yield application


@pytest.fixture
async def client(app: FastAPI) -> AsyncIterator[httpx.AsyncClient]:
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as c:
        yield c


@pytest.fixture
def admin() -> dict[str, str]:
    return {"Authorization": f"Bearer {ADMIN_TOKEN}"}


@pytest.fixture
async def make_service(
    client: httpx.AsyncClient, admin: dict[str, str]
) -> Callable[[str], Awaitable[tuple[UUID, dict[str, str]]]]:
    async def _make(name: str = "svc-a") -> tuple[UUID, dict[str, str]]:
        resp = await client.post("/v1/admin/services", json={"name": name}, headers=admin)
        assert resp.status_code == 201, resp.text
        body = resp.json()
        return UUID(body["id"]), {"Authorization": f"Bearer {body['api_key']}"}

    return _make


@pytest.fixture
async def worker(settings: Settings, engine: AsyncEngine) -> AsyncIterator[Worker]:
    w = Worker(settings)
    await w.start()
    yield w
    await w.stop()


@pytest.fixture
async def sink() -> AsyncIterator[str]:
    """Run the real alert-sink app on a free port; yields its webhook URL."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    sink_main.RECEIVED.clear()
    server = uvicorn.Server(
        uvicorn.Config(sink_main.app, host="127.0.0.1", port=port, log_config=None)
    )
    task = asyncio.create_task(server.serve())
    while not server.started:
        await asyncio.sleep(0.02)
    yield f"http://127.0.0.1:{port}/webhook"
    server.should_exit = True
    await task


async def wait_for(
    predicate: Callable[[], Awaitable[bool]], timeout: float = 15.0, interval: float = 0.1
) -> None:
    loop = asyncio.get_running_loop()
    deadline = loop.time() + timeout
    while True:
        if await predicate():
            return
        if loop.time() > deadline:
            raise AssertionError("condition not met in time")
        await asyncio.sleep(interval)


async def count_rows(engine: AsyncEngine, table: str) -> int:
    async with engine.connect() as conn:
        return int((await conn.execute(text(f"SELECT count(*) FROM {table}"))).scalar_one())  # noqa: S608


def event(**overrides: Any) -> dict[str, Any]:
    from datetime import UTC, datetime

    body: dict[str, Any] = {
        "timestamp": datetime.now(UTC).isoformat(),
        "level": "INFO",
        "message": "something happened",
    }
    body.update(overrides)
    return body
