"""Rule evaluation against an in-memory repository and a fake clock."""

from datetime import UTC, datetime, timedelta
from uuid import UUID, uuid4

from logstream.core.rules import (
    AlertEvaluator,
    FiredAlert,
    RuleSpec,
    in_cooldown,
    rule_applies,
    should_fire,
    window_start,
)

SVC_A = uuid4()
SVC_B = uuid4()
T0 = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


def make_rule(**kw: object) -> RuleSpec:
    base: dict[str, object] = {
        "id": uuid4(),
        "name": "r",
        "service_id": None,
        "min_level": 40,
        "threshold": 3,
        "window_seconds": 60,
        "cooldown_seconds": 300,
        "webhook_url": "http://x/hook",
    }
    base.update(kw)
    return RuleSpec(**base)  # type: ignore[arg-type]


class FakeClock:
    def __init__(self, now: datetime) -> None:
        self.now = now

    def __call__(self) -> datetime:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class FakeRepo:
    def __init__(self, rules: list[RuleSpec]) -> None:
        self.rules = rules
        self.events: list[tuple[datetime, UUID, int]] = []
        self.alerts: list[tuple[UUID, datetime]] = []

    def add_event(self, at: datetime, service: UUID, level: int) -> None:
        self.events.append((at, service, level))

    async def matching_rules(self, service_id: UUID, level_no: int) -> list[RuleSpec]:
        return [r for r in self.rules if rule_applies(r, service_id, level_no)]

    async def count_events(
        self, rule: RuleSpec, service_id: UUID, since: datetime, until: datetime
    ) -> int:
        return sum(
            1
            for at, svc, lvl in self.events
            if since <= at <= until
            and lvl >= rule.min_level
            and (rule.service_id is None or svc == rule.service_id)
        )

    async def fire_if_due(
        self, rule: RuleSpec, service_id: UUID, count: int, now: datetime
    ) -> FiredAlert | None:
        last = max((t for rid, t in self.alerts if rid == rule.id), default=None)
        if in_cooldown(rule, last, now):
            return None
        self.alerts.append((rule.id, now))
        return FiredAlert(uuid4(), rule, service_id, "svc", now, count)


def test_rule_applies_filters_service_and_level() -> None:
    any_service = make_rule()
    only_a = make_rule(service_id=SVC_A)
    assert rule_applies(any_service, SVC_B, 40)
    assert rule_applies(only_a, SVC_A, 50)
    assert not rule_applies(only_a, SVC_B, 50)
    assert not rule_applies(any_service, SVC_A, 30)


def test_window_and_cooldown_math() -> None:
    rule = make_rule(window_seconds=60, cooldown_seconds=10)
    assert window_start(rule, T0) == T0 - timedelta(seconds=60)
    assert not in_cooldown(rule, None, T0)
    assert in_cooldown(rule, T0, T0 + timedelta(seconds=9))
    assert not in_cooldown(rule, T0, T0 + timedelta(seconds=10))


def test_should_fire_needs_threshold_and_no_cooldown() -> None:
    rule = make_rule()
    assert not should_fire(rule, 2, None, T0)
    assert should_fire(rule, 3, None, T0)
    assert not should_fire(rule, 9, T0, T0 + timedelta(seconds=1))


async def test_fires_once_at_threshold() -> None:
    clock = FakeClock(T0)
    repo = FakeRepo([make_rule()])
    evaluator = AlertEvaluator(repo, clock)
    for _ in range(2):
        repo.add_event(clock.now, SVC_A, 40)
        assert await evaluator.evaluate(SVC_A, 40) == []
        clock.advance(1)
    repo.add_event(clock.now, SVC_A, 40)
    fired = await evaluator.evaluate(SVC_A, 40)
    assert len(fired) == 1
    assert fired[0].event_count == 3


async def test_cooldown_suppresses_then_allows_again() -> None:
    clock = FakeClock(T0)
    repo = FakeRepo([make_rule(cooldown_seconds=300, window_seconds=60)])
    evaluator = AlertEvaluator(repo, clock)
    for _ in range(3):
        repo.add_event(clock.now, SVC_A, 50)
    assert len(await evaluator.evaluate(SVC_A, 50)) == 1

    clock.advance(100)  # still cooling down, more errors keep arriving
    for _ in range(5):
        repo.add_event(clock.now, SVC_A, 50)
    assert await evaluator.evaluate(SVC_A, 50) == []

    clock.advance(250)  # cooldown over (350s since the alert)
    for _ in range(3):
        repo.add_event(clock.now, SVC_A, 50)
    assert len(await evaluator.evaluate(SVC_A, 50)) == 1


async def test_old_events_fall_out_of_the_window() -> None:
    clock = FakeClock(T0)
    repo = FakeRepo([make_rule(window_seconds=30)])
    evaluator = AlertEvaluator(repo, clock)
    for _ in range(2):
        repo.add_event(clock.now, SVC_A, 40)
    clock.advance(31)  # first two are now outside the window
    repo.add_event(clock.now, SVC_A, 40)
    assert await evaluator.evaluate(SVC_A, 40) == []


async def test_lower_level_events_do_not_count() -> None:
    clock = FakeClock(T0)
    repo = FakeRepo([make_rule(min_level=40)])
    for _ in range(10):
        repo.add_event(clock.now, SVC_A, 30)
    repo.add_event(clock.now, SVC_A, 40)
    assert await AlertEvaluator(repo, clock).evaluate(SVC_A, 40) == []


async def test_service_scoped_rule_ignores_other_services() -> None:
    clock = FakeClock(T0)
    repo = FakeRepo([make_rule(service_id=SVC_A)])
    for _ in range(5):
        repo.add_event(clock.now, SVC_B, 40)
    assert await AlertEvaluator(repo, clock).evaluate(SVC_B, 40) == []


async def test_any_service_rule_counts_across_services() -> None:
    clock = FakeClock(T0)
    repo = FakeRepo([make_rule(service_id=None, threshold=4)])
    for svc in (SVC_A, SVC_B, SVC_A, SVC_B):
        repo.add_event(clock.now, svc, 40)
    assert len(await AlertEvaluator(repo, clock).evaluate(SVC_B, 40)) == 1
