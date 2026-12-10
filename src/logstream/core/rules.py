"""Alert rule evaluation. Pure logic plus a repository protocol, so it can run on a fake clock."""

from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Protocol
from uuid import UUID


@dataclass(frozen=True, slots=True)
class RuleSpec:
    id: UUID
    name: str
    service_id: UUID | None
    min_level: int
    threshold: int
    window_seconds: int
    cooldown_seconds: int
    webhook_url: str


@dataclass(frozen=True, slots=True)
class FiredAlert:
    id: UUID
    rule: RuleSpec
    service_id: UUID
    service_name: str
    fired_at: datetime
    event_count: int


def rule_applies(rule: RuleSpec, service_id: UUID, level_no: int) -> bool:
    return level_no >= rule.min_level and rule.service_id in (None, service_id)


def window_start(rule: RuleSpec, now: datetime) -> datetime:
    return now - timedelta(seconds=rule.window_seconds)


def in_cooldown(rule: RuleSpec, last_fired_at: datetime | None, now: datetime) -> bool:
    if last_fired_at is None:
        return False
    return now < last_fired_at + timedelta(seconds=rule.cooldown_seconds)


def should_fire(rule: RuleSpec, count: int, last_fired_at: datetime | None, now: datetime) -> bool:
    return count >= rule.threshold and not in_cooldown(rule, last_fired_at, now)


class AlertRepository(Protocol):
    async def matching_rules(self, service_id: UUID, level_no: int) -> list[RuleSpec]: ...

    async def count_events(
        self, rule: RuleSpec, service_id: UUID, since: datetime, until: datetime
    ) -> int: ...

    async def fire_if_due(
        self, rule: RuleSpec, service_id: UUID, count: int, now: datetime
    ) -> FiredAlert | None:
        """Atomically re-check the cooldown and store the alert. None if one was fired already."""
        ...


class AlertEvaluator:
    def __init__(
        self,
        repo: AlertRepository,
        clock: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self._repo = repo
        self._clock = clock

    async def evaluate(self, service_id: UUID, level_no: int) -> list[FiredAlert]:
        fired: list[FiredAlert] = []
        now = self._clock()
        for rule in await self._repo.matching_rules(service_id, level_no):
            count = await self._repo.count_events(rule, service_id, window_start(rule, now), now)
            if count < rule.threshold:
                continue
            alert = await self._repo.fire_if_due(rule, service_id, count, now)
            if alert is not None:
                fired.append(alert)
        return fired
