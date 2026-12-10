import uuid
from datetime import UTC, datetime

from sqlalchemy import func, select, tuple_, update
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from logstream.core.pagination import decode_cursor, encode_cursor
from logstream.core.rules import FiredAlert, RuleSpec, in_cooldown
from logstream.core.schemas import QueueMessage, RuleIn
from logstream.core.security import hash_api_key
from logstream.db.models import Alert, AlertRule, LogEvent, Service


def to_spec(rule: AlertRule) -> RuleSpec:
    return RuleSpec(
        id=rule.id,
        name=rule.name,
        service_id=rule.service_id,
        min_level=rule.min_level,
        threshold=rule.threshold,
        window_seconds=rule.window_seconds,
        cooldown_seconds=rule.cooldown_seconds,
        webhook_url=rule.webhook_url,
    )


class ServiceRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create(self, name: str, api_key: str, key_prefix: str) -> Service:
        service = Service(name=name, key_hash=hash_api_key(api_key), key_prefix=key_prefix)
        self.session.add(service)
        await self.session.flush()
        await self.session.refresh(service)
        return service

    async def authenticate(self, api_key: str) -> Service | None:
        stmt = select(Service).where(
            Service.key_hash == hash_api_key(api_key), Service.revoked_at.is_(None)
        )
        return (await self.session.execute(stmt)).scalar_one_or_none()

    async def list(self) -> list[Service]:
        stmt = select(Service).order_by(Service.created_at, Service.name)
        return list((await self.session.execute(stmt)).scalars())

    async def get(self, service_id: uuid.UUID) -> Service | None:
        return await self.session.get(Service, service_id)

    async def get_active_by_name(self, name: str) -> Service | None:
        stmt = select(Service).where(Service.name == name, Service.revoked_at.is_(None))
        return (await self.session.execute(stmt)).scalar_one_or_none()

    async def revoke(self, service_id: uuid.UUID) -> Service | None:
        service = await self.session.get(Service, service_id)
        if service is None:
            return None
        if service.revoked_at is None:
            service.revoked_at = datetime.now(UTC)
            await self.session.flush()
        return service


class LogRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def insert_ignore_duplicate(self, msg: QueueMessage) -> bool:
        """Insert an event; returns False when the event_id was already stored."""
        ev = msg.event
        stmt = (
            pg_insert(LogEvent)
            .values(
                event_id=ev.event_id,
                service_id=msg.service_id,
                timestamp=ev.timestamp,
                received_at=msg.received_at,
                level=ev.level.no,
                message=ev.message,
                attributes=ev.attributes,
                trace_id=ev.trace_id,
            )
            .on_conflict_do_nothing(index_elements=[LogEvent.event_id])
            .returning(LogEvent.id)
        )
        return (await self.session.execute(stmt)).scalar_one_or_none() is not None

    async def search(
        self,
        *,
        service: str | None,
        min_level: int | None,
        since: datetime | None,
        until: datetime | None,
        text: str | None,
        limit: int,
        cursor: str | None,
    ) -> tuple[list[tuple[LogEvent, str]], str | None]:
        stmt = select(LogEvent, Service.name).join(Service, Service.id == LogEvent.service_id)
        if service:
            stmt = stmt.where(Service.name == service)
        if min_level is not None:
            stmt = stmt.where(LogEvent.level >= min_level)
        if since:
            stmt = stmt.where(LogEvent.timestamp >= since)
        if until:
            stmt = stmt.where(LogEvent.timestamp < until)
        if text:
            escaped = text.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")
            stmt = stmt.where(LogEvent.message.ilike(f"%{escaped}%", escape="\\"))
        if cursor:
            ts, ident = decode_cursor(cursor)
            stmt = stmt.where(tuple_(LogEvent.timestamp, LogEvent.id) < (ts, int(ident)))
        stmt = stmt.order_by(LogEvent.timestamp.desc(), LogEvent.id.desc()).limit(limit + 1)
        rows = [(r[0], r[1]) for r in (await self.session.execute(stmt)).all()]
        next_cursor = None
        if len(rows) > limit:
            rows = rows[:limit]
            last = rows[-1][0]
            next_cursor = encode_cursor(last.timestamp, last.id)
        return rows, next_cursor

    async def count_events(
        self, *, service_id: uuid.UUID | None, min_level: int, since: datetime, until: datetime
    ) -> int:
        stmt = (
            select(func.count())
            .select_from(LogEvent)
            .where(
                LogEvent.level >= min_level,
                LogEvent.received_at >= since,
                LogEvent.received_at <= until,
            )
        )
        if service_id is not None:
            stmt = stmt.where(LogEvent.service_id == service_id)
        return int((await self.session.execute(stmt)).scalar_one())


class RuleRepository:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create(self, data: RuleIn) -> AlertRule:
        rule = AlertRule(**self._values(data))
        self.session.add(rule)
        await self.session.flush()
        await self.session.refresh(rule)
        return rule

    @staticmethod
    def _values(data: RuleIn) -> dict[str, object]:
        return {
            "name": data.name,
            "service_id": data.service_id,
            "min_level": data.min_level.no,
            "threshold": data.threshold,
            "window_seconds": data.window_seconds,
            "cooldown_seconds": data.cooldown_seconds,
            "webhook_url": str(data.webhook_url),
            "enabled": data.enabled,
        }

    async def get(self, rule_id: uuid.UUID) -> AlertRule | None:
        return await self.session.get(AlertRule, rule_id)

    async def list(self) -> list[AlertRule]:
        stmt = select(AlertRule).order_by(AlertRule.created_at, AlertRule.name)
        return list((await self.session.execute(stmt)).scalars())

    async def get_by_name(self, name: str) -> AlertRule | None:
        stmt = select(AlertRule).where(AlertRule.name == name)
        return (await self.session.execute(stmt)).scalars().first()

    async def update(self, rule_id: uuid.UUID, data: RuleIn) -> AlertRule | None:
        rule = await self.session.get(AlertRule, rule_id)
        if rule is None:
            return None
        for key, value in self._values(data).items():
            setattr(rule, key, value)
        rule.updated_at = datetime.now(UTC)
        await self.session.flush()
        return rule

    async def delete(self, rule_id: uuid.UUID) -> bool:
        rule = await self.session.get(AlertRule, rule_id)
        if rule is None:
            return False
        await self.session.delete(rule)
        await self.session.flush()
        return True


class AlertRepo:
    """Alert persistence. Implements core.rules.AlertRepository on top of PostgreSQL."""

    def __init__(self, factory: async_sessionmaker[AsyncSession]) -> None:
        self._factory = factory

    async def matching_rules(self, service_id: uuid.UUID, level_no: int) -> list[RuleSpec]:
        stmt = select(AlertRule).where(
            AlertRule.enabled.is_(True),
            AlertRule.min_level <= level_no,
            (AlertRule.service_id.is_(None)) | (AlertRule.service_id == service_id),
        )
        async with self._factory() as session:
            return [to_spec(r) for r in (await session.execute(stmt)).scalars()]

    async def count_events(
        self, rule: RuleSpec, service_id: uuid.UUID, since: datetime, until: datetime
    ) -> int:
        async with self._factory() as session:
            return await LogRepository(session).count_events(
                service_id=rule.service_id,
                min_level=rule.min_level,
                since=since,
                until=until,
            )

    async def fire_if_due(
        self, rule: RuleSpec, service_id: uuid.UUID, count: int, now: datetime
    ) -> FiredAlert | None:
        async with self._factory() as session, session.begin():
            # Lock the rule row so concurrent workers serialize on the cooldown check.
            locked = (
                await session.execute(
                    select(AlertRule.id).where(AlertRule.id == rule.id).with_for_update()
                )
            ).scalar_one_or_none()
            if locked is None:
                return None  # rule deleted meanwhile
            last = (
                await session.execute(
                    select(func.max(Alert.fired_at)).where(Alert.rule_id == rule.id)
                )
            ).scalar_one()
            if in_cooldown(rule, last, now):
                return None
            service_name = (
                await session.execute(select(Service.name).where(Service.id == service_id))
            ).scalar_one_or_none()
            alert = Alert(
                rule_id=rule.id,
                rule_name=rule.name,
                service_id=service_id,
                service_name=service_name,
                fired_at=now,
                event_count=count,
                threshold=rule.threshold,
                window_seconds=rule.window_seconds,
                min_level=rule.min_level,
                webhook_url=rule.webhook_url,
            )
            session.add(alert)
            await session.flush()
            return FiredAlert(
                id=alert.id,
                rule=rule,
                service_id=service_id,
                service_name=service_name or "",
                fired_at=now,
                event_count=count,
            )

    async def record_delivery(
        self,
        alert_id: uuid.UUID,
        *,
        delivered: bool,
        attempts: int,
        error: str | None,
    ) -> None:
        async with self._factory() as session, session.begin():
            await session.execute(
                update(Alert)
                .where(Alert.id == alert_id)
                .values(
                    delivery_status="delivered" if delivered else "failed",
                    delivery_attempts=attempts,
                    last_error=error,
                    delivered_at=datetime.now(UTC) if delivered else None,
                )
            )

    @staticmethod
    async def list_page(
        session: AsyncSession,
        *,
        rule_id: uuid.UUID | None,
        since: datetime | None,
        limit: int,
        cursor: str | None,
    ) -> tuple[list[Alert], str | None]:
        stmt = select(Alert)
        if rule_id:
            stmt = stmt.where(Alert.rule_id == rule_id)
        if since:
            stmt = stmt.where(Alert.fired_at >= since)
        if cursor:
            ts, ident = decode_cursor(cursor)
            stmt = stmt.where(tuple_(Alert.fired_at, Alert.id) < (ts, uuid.UUID(ident)))
        stmt = stmt.order_by(Alert.fired_at.desc(), Alert.id.desc()).limit(limit + 1)
        rows = list((await session.execute(stmt)).scalars())
        next_cursor = None
        if len(rows) > limit:
            rows = rows[:limit]
            next_cursor = encode_cursor(rows[-1].fired_at, rows[-1].id)
        return rows, next_cursor


__all__ = [
    "AlertRepo",
    "LogRepository",
    "RuleRepository",
    "ServiceRepository",
    "to_spec",
]
