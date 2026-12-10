import asyncio
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID, uuid4

import httpx
from sqlalchemy.ext.asyncio import AsyncEngine, AsyncSession, async_sessionmaker

from logstream.core.levels import Level
from logstream.core.schemas import LogEventIn, QueueMessage
from logstream.db.repositories import LogRepository
from logstream.worker.processor import Worker
from tests.integration.conftest import count_rows, event, wait_for

MakeService = Callable[[str], Awaitable[tuple[UUID, dict[str, str]]]]


def rule_body(**kw: Any) -> dict[str, Any]:
    body: dict[str, Any] = {
        "name": "burst",
        "min_level": "ERROR",
        "threshold": 3,
        "window_seconds": 60,
        "cooldown_seconds": 120,
        "webhook_url": "http://localhost:9/hook",
    }
    body.update(kw)
    return body


async def test_service_lifecycle(client: httpx.AsyncClient, admin: dict[str, str]) -> None:
    created = await client.post("/v1/admin/services", json={"name": "billing"}, headers=admin)
    assert created.status_code == 201
    body = created.json()
    assert body["api_key"].startswith("lsk_")
    assert body["key_prefix"] == body["api_key"][:8]

    listed = (await client.get("/v1/admin/services", headers=admin)).json()
    assert [s["name"] for s in listed] == ["billing"]
    assert "api_key" not in listed[0]  # the plain key is only returned once

    dup = await client.post("/v1/admin/services", json={"name": "billing"}, headers=admin)
    assert dup.status_code == 409

    revoked = await client.post(f"/v1/admin/services/{body['id']}/revoke", headers=admin)
    assert revoked.json()["revoked_at"] is not None
    # a revoked name can be reused
    again = await client.post("/v1/admin/services", json={"name": "billing"}, headers=admin)
    assert again.status_code == 201
    missing = await client.post(f"/v1/admin/services/{uuid4()}/revoke", headers=admin)
    assert missing.status_code == 404


async def test_key_is_stored_hashed(
    client: httpx.AsyncClient, admin: dict[str, str], engine: AsyncEngine
) -> None:
    from sqlalchemy import text

    key = (await client.post("/v1/admin/services", json={"name": "x"}, headers=admin)).json()[
        "api_key"
    ]
    async with engine.connect() as conn:
        stored = (await conn.execute(text("SELECT key_hash FROM services"))).scalar_one()
    assert stored != key
    assert len(stored) == 64


async def test_service_name_validation(client: httpx.AsyncClient, admin: dict[str, str]) -> None:
    for name in ("", "has space", "x" * 65):
        resp = await client.post("/v1/admin/services", json={"name": name}, headers=admin)
        assert resp.status_code == 422


async def test_rule_crud(
    client: httpx.AsyncClient, admin: dict[str, str], make_service: MakeService
) -> None:
    service_id, _ = await make_service("svc-a")
    created = await client.post(
        "/v1/admin/rules", json=rule_body(service_id=str(service_id)), headers=admin
    )
    assert created.status_code == 201
    rule = created.json()
    assert rule["min_level"] == "ERROR"
    assert rule["service_id"] == str(service_id)

    got = await client.get(f"/v1/admin/rules/{rule['id']}", headers=admin)
    assert got.json()["name"] == "burst"

    updated = await client.put(
        f"/v1/admin/rules/{rule['id']}",
        json=rule_body(threshold=9, min_level="CRITICAL", enabled=False),
        headers=admin,
    )
    assert updated.status_code == 200
    assert updated.json()["threshold"] == 9
    assert updated.json()["min_level"] == "CRITICAL"
    assert updated.json()["service_id"] is None
    assert updated.json()["enabled"] is False

    assert len((await client.get("/v1/admin/rules", headers=admin)).json()) == 1
    assert (await client.delete(f"/v1/admin/rules/{rule['id']}", headers=admin)).status_code == 204
    assert (await client.get(f"/v1/admin/rules/{rule['id']}", headers=admin)).status_code == 404
    assert (await client.delete(f"/v1/admin/rules/{rule['id']}", headers=admin)).status_code == 404
    assert (
        await client.put(f"/v1/admin/rules/{uuid4()}", json=rule_body(), headers=admin)
    ).status_code == 404


async def test_rule_validation(client: httpx.AsyncClient, admin: dict[str, str]) -> None:
    for bad in (
        rule_body(webhook_url="ftp://example.com/x"),
        rule_body(webhook_url="javascript:alert(1)"),
        rule_body(threshold=0),
        rule_body(min_level="LOUD"),
        rule_body(service_id=str(uuid4())),  # unknown service
    ):
        resp = await client.post("/v1/admin/rules", json=bad, headers=admin)
        assert resp.status_code == 422, bad
    unknown = await client.put(
        f"/v1/admin/rules/{uuid4()}", json=rule_body(service_id=str(uuid4())), headers=admin
    )
    assert unknown.status_code in (404, 422)


async def seed_logs(
    factory: async_sessionmaker[AsyncSession],
    service_id: UUID,
    name: str,
    rows: list[dict[str, Any]],
) -> None:
    async with factory() as session, session.begin():
        repo = LogRepository(session)
        for row in rows:
            msg = QueueMessage(
                service_id=service_id,
                service_name=name,
                event=LogEventIn(
                    timestamp=row["ts"],
                    level=row.get("level", Level.INFO),
                    message=row.get("message", "m"),
                ),
            )
            assert await repo.insert_ignore_duplicate(msg)


async def test_cursor_pagination_walks_every_row_once(
    client: httpx.AsyncClient,
    admin: dict[str, str],
    make_service: MakeService,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    service_id, _ = await make_service("svc-a")
    base = datetime(2026, 1, 1, tzinfo=UTC)
    # ten rows; several share a timestamp so the id tiebreaker matters
    rows = [{"ts": base + timedelta(seconds=i // 3), "message": f"m{i}"} for i in range(10)]
    await seed_logs(session_factory, service_id, "svc-a", rows)

    seen: list[int] = []
    cursor: str | None = None
    pages = 0
    while True:
        params: dict[str, Any] = {"limit": 3}
        if cursor:
            params["cursor"] = cursor
        page = (await client.get("/v1/logs", params=params, headers=admin)).json()
        seen.extend(item["id"] for item in page["items"])
        pages += 1
        cursor = page["next_cursor"]
        if cursor is None:
            break
    assert pages == 4
    assert len(seen) == len(set(seen)) == 10
    assert seen == sorted(seen, reverse=True)  # same-timestamp rows ordered by id desc


async def test_filters(
    client: httpx.AsyncClient,
    admin: dict[str, str],
    make_service: MakeService,
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    a, _ = await make_service("svc-a")
    b, _ = await make_service("svc-b")
    t = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    await seed_logs(
        session_factory,
        a,
        "svc-a",
        [
            {"ts": t, "level": Level.DEBUG, "message": "cache warmup"},
            {
                "ts": t + timedelta(minutes=1),
                "level": Level.ERROR,
                "message": "Payment FAILED 100%",
            },
            {"ts": t + timedelta(minutes=2), "level": Level.CRITICAL, "message": "db_down"},
        ],
    )
    await seed_logs(
        session_factory, b, "svc-b", [{"ts": t + timedelta(minutes=3), "message": "hello"}]
    )

    async def q(**params: Any) -> list[str]:
        resp = await client.get("/v1/logs", params=params, headers=admin)
        assert resp.status_code == 200, resp.text
        return [i["message"] for i in resp.json()["items"]]

    assert await q(service="svc-b") == ["hello"]
    assert await q(service="svc-a", min_level="ERROR") == ["db_down", "Payment FAILED 100%"]
    assert await q(q="payment failed") == ["Payment FAILED 100%"]
    assert await q(q="100%") == ["Payment FAILED 100%"]  # % is literal
    assert await q(q="db_down") == ["db_down"]
    assert await q(q="db%down") == []
    since = (t + timedelta(minutes=1)).isoformat()
    until = (t + timedelta(minutes=3)).isoformat()
    assert await q(since=since, until=until) == ["db_down", "Payment FAILED 100%"]
    assert (
        await client.get("/v1/logs", params={"cursor": "garbage"}, headers=admin)
    ).status_code == 422
    assert (
        await client.get("/v1/logs", params={"since": "2026-01-01T00:00:00"}, headers=admin)
    ).status_code == 422
    assert (await client.get("/v1/logs", params={"limit": 0}, headers=admin)).status_code == 422


async def test_alert_fires_once_per_cooldown_and_hits_the_webhook(
    client: httpx.AsyncClient,
    admin: dict[str, str],
    make_service: MakeService,
    worker: Worker,
    sink: str,
    engine: AsyncEngine,
) -> None:
    service_id, headers = await make_service("svc-a")
    other_id, other_headers = await make_service("svc-b")
    rule = (
        await client.post(
            "/v1/admin/rules",
            json=rule_body(webhook_url=sink, service_id=str(service_id), threshold=3),
            headers=admin,
        )
    ).json()

    # Errors on another service and low-level noise on this one must not trigger it.
    await client.post(
        "/v1/logs/batch",
        json={"events": [event(level="ERROR") for _ in range(5)]},
        headers=other_headers,
    )
    await client.post(
        "/v1/logs/batch",
        json={"events": [event(level="INFO") for _ in range(5)]},
        headers=headers,
    )

    async def processed(n: int) -> bool:
        return await count_rows(engine, "log_events") >= n

    await wait_for(lambda: processed(10))
    assert await count_rows(engine, "alerts") == 0

    await client.post(
        "/v1/logs/batch",
        json={"events": [event(level="ERROR", message=f"boom {i}") for i in range(4)]},
        headers=headers,
    )

    async def delivered() -> bool:
        alerts = (await client.get("/v1/alerts", headers=admin)).json()["items"]
        return bool(alerts) and alerts[0]["delivery_status"] == "delivered"

    await wait_for(delivered)

    # More errors inside the cooldown must not produce a second alert.
    await client.post(
        "/v1/logs/batch",
        json={"events": [event(level="CRITICAL") for _ in range(5)]},
        headers=headers,
    )
    await wait_for(lambda: processed(19))
    await asyncio.sleep(0.5)

    alerts = (await client.get("/v1/alerts", headers=admin)).json()["items"]
    assert len(alerts) == 1
    alert = alerts[0]
    assert alert["rule_id"] == rule["id"]
    assert alert["service"] == "svc-a"
    assert alert["event_count"] >= 3
    assert alert["delivery_attempts"] == 1

    from logstream.alert_sink import main as sink_main

    assert len(sink_main.RECEIVED) == 1
    payload = sink_main.RECEIVED[0]
    assert payload["rule_name"] == "burst"
    assert payload["service"] == "svc-a"
    assert payload["threshold"] == 3
    assert payload["min_level"] == "ERROR"
    assert payload["alert_id"] == alert["id"]
    assert other_id != service_id


async def test_failed_webhook_is_recorded(
    client: httpx.AsyncClient,
    admin: dict[str, str],
    make_service: MakeService,
    worker: Worker,
) -> None:
    _, headers = await make_service("svc-a")
    await client.post(
        "/v1/admin/rules",
        json=rule_body(threshold=1, webhook_url="http://127.0.0.1:9/nothing-listens"),
        headers=admin,
    )
    await client.post("/v1/logs", json=event(level="ERROR"), headers=headers)

    async def failed() -> bool:
        alerts = (await client.get("/v1/alerts", headers=admin)).json()["items"]
        return bool(alerts) and alerts[0]["delivery_status"] == "failed"

    await wait_for(failed)
    alert = (await client.get("/v1/alerts", headers=admin)).json()["items"][0]
    assert alert["delivery_attempts"] == 3
    assert alert["last_error"]


async def test_alerts_pagination_and_filters(
    client: httpx.AsyncClient,
    admin: dict[str, str],
    session_factory: async_sessionmaker[AsyncSession],
) -> None:
    from logstream.db.models import Alert

    base = datetime(2026, 1, 1, tzinfo=UTC)
    async with session_factory() as session, session.begin():
        for i in range(5):
            session.add(
                Alert(
                    rule_name=f"r{i}",
                    fired_at=base + timedelta(minutes=i),
                    event_count=1,
                    threshold=1,
                    window_seconds=60,
                    min_level=40,
                    webhook_url="http://x",
                )
            )
    first = (await client.get("/v1/alerts", params={"limit": 2}, headers=admin)).json()
    assert [a["rule_name"] for a in first["items"]] == ["r4", "r3"]
    second = (
        await client.get(
            "/v1/alerts", params={"limit": 2, "cursor": first["next_cursor"]}, headers=admin
        )
    ).json()
    assert [a["rule_name"] for a in second["items"]] == ["r2", "r1"]
    since = (base + timedelta(minutes=3)).isoformat()
    recent = (await client.get("/v1/alerts", params={"since": since}, headers=admin)).json()
    assert len(recent["items"]) == 2 and recent["next_cursor"] is None
    assert (
        await client.get("/v1/alerts", params={"cursor": "zzz"}, headers=admin)
    ).status_code == 422
