import asyncio
from datetime import UTC, datetime
from uuid import UUID

from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from logstream.core.rules import RuleSpec
from logstream.db.models import AlertRule, Service
from logstream.db.repositories import AlertRepo, to_spec
from tests.integration.conftest import count_rows


async def test_concurrent_workers_fire_at_most_once_per_cooldown(
    session_factory: async_sessionmaker[AsyncSession], engine: AsyncEngine
) -> None:
    async with session_factory() as session, session.begin():
        svc = Service(name="s", key_hash="h" * 64, key_prefix="lsk_")
        session.add(svc)
        await session.flush()
        rule = AlertRule(
            name="r",
            service_id=None,
            min_level=40,
            threshold=1,
            window_seconds=60,
            cooldown_seconds=300,
            webhook_url="http://x",
        )
        session.add(rule)
        await session.flush()
        spec: RuleSpec = to_spec(rule)
        service_id: UUID = svc.id

    repo = AlertRepo(session_factory)
    now = datetime.now(UTC)
    results = await asyncio.gather(*(repo.fire_if_due(spec, service_id, 5, now) for _ in range(8)))
    assert sum(r is not None for r in results) == 1
    assert await count_rows(engine, "alerts") == 1
