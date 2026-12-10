from datetime import UTC, datetime
from uuid import UUID

import pytest
from pydantic import ValidationError

from logstream.core.schemas import LogEventIn, RuleIn

NOW = datetime(2026, 1, 1, tzinfo=UTC)


def make(**overrides: object) -> LogEventIn:
    data: dict[str, object] = {"timestamp": NOW, "level": "INFO", "message": "hello"}
    data.update(overrides)
    return LogEventIn.model_validate(data)


def test_event_id_is_generated_when_missing() -> None:
    assert isinstance(make().event_id, UUID)


def test_event_id_is_kept_when_provided() -> None:
    eid = "6f1d0c52-8d3a-4c57-9a0e-0b6a2b0c3d11"
    assert str(make(event_id=eid).event_id) == eid


def test_naive_timestamp_rejected() -> None:
    with pytest.raises(ValidationError):
        make(timestamp="2026-01-01T00:00:00")


def test_timestamp_with_offset_accepted() -> None:
    assert make(timestamp="2026-01-01T00:00:00+02:00").timestamp.utcoffset() is not None


@pytest.mark.parametrize("level", ["debug", "TRACE", "", 5])
def test_invalid_level_rejected(level: object) -> None:
    with pytest.raises(ValidationError):
        make(level=level)


@pytest.mark.parametrize("level", ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"])
def test_valid_levels(level: str) -> None:
    assert make(level=level).level.value == level


def test_message_limits() -> None:
    with pytest.raises(ValidationError):
        make(message="")
    with pytest.raises(ValidationError):
        make(message="x" * 8193)
    assert make(message="x" * 8192)


def test_message_rejects_nul() -> None:
    with pytest.raises(ValidationError):
        make(message="bad\x00byte")


def test_unknown_fields_rejected_so_service_cannot_be_spoofed() -> None:
    with pytest.raises(ValidationError):
        make(service="someone-else")


def test_attributes_size_bound() -> None:
    with pytest.raises(ValidationError):
        make(attributes={"blob": "x" * 9000})
    assert make(attributes={"user": 42, "tags": ["a", "b"]}).attributes


def test_attributes_depth_bound() -> None:
    nested: dict[str, object] = {"v": 1}
    for _ in range(6):
        nested = {"n": nested}
    with pytest.raises(ValidationError):
        make(attributes=nested)


def test_attributes_reject_nul() -> None:
    with pytest.raises(ValidationError):
        make(attributes={"k": "a\x00b"})


def test_trace_id_length() -> None:
    with pytest.raises(ValidationError):
        make(trace_id="t" * 65)


def rule(**overrides: object) -> RuleIn:
    data: dict[str, object] = {
        "name": "r",
        "threshold": 5,
        "window_seconds": 60,
        "cooldown_seconds": 30,
        "webhook_url": "https://example.com/hook",
    }
    data.update(overrides)
    return RuleIn.model_validate(data)


@pytest.mark.parametrize(
    "url", ["ftp://example.com/x", "javascript:alert(1)", "file:///etc/passwd", "nope"]
)
def test_rule_rejects_non_http_webhooks(url: str) -> None:
    with pytest.raises(ValidationError):
        rule(webhook_url=url)


def test_rule_accepts_http_and_https() -> None:
    assert rule(webhook_url="http://sink:8011/webhook")
    assert rule()


@pytest.mark.parametrize(
    "field,value", [("threshold", 0), ("window_seconds", 0), ("cooldown_seconds", -1)]
)
def test_rule_bounds(field: str, value: int) -> None:
    with pytest.raises(ValidationError):
        rule(**{field: value})
