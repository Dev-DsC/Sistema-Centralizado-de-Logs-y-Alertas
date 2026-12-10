"""Pydantic models shared by the API, the broker messages and the worker."""

import json
from datetime import UTC, datetime
from typing import Annotated, Any
from uuid import UUID, uuid4

from pydantic import (
    AnyHttpUrl,
    AwareDatetime,
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
)

from logstream.core.levels import Level

MAX_ATTRIBUTES_BYTES = 8 * 1024
MAX_ATTRIBUTES_DEPTH = 5
MAX_MESSAGE_LENGTH = 8192


def _depth(value: Any, current: int = 1) -> int:
    if isinstance(value, dict):
        return max((_depth(v, current + 1) for v in value.values()), default=current)
    if isinstance(value, list):
        return max((_depth(v, current + 1) for v in value), default=current)
    return current


class LogEventIn(BaseModel):
    """One log event as sent by a client."""

    model_config = ConfigDict(extra="forbid")

    event_id: UUID = Field(default_factory=uuid4)
    timestamp: AwareDatetime
    level: Level
    message: str = Field(min_length=1, max_length=MAX_MESSAGE_LENGTH)
    attributes: dict[str, Any] | None = None
    trace_id: str | None = Field(default=None, min_length=1, max_length=64)

    @field_validator("message")
    @classmethod
    def _no_nul(cls, v: str) -> str:
        if "\x00" in v:
            raise ValueError("message must not contain NUL characters")
        return v

    @field_validator("attributes")
    @classmethod
    def _bounded_attributes(cls, v: dict[str, Any] | None) -> dict[str, Any] | None:
        if v is None:
            return v
        try:
            encoded = json.dumps(v, separators=(",", ":"))
        except (TypeError, ValueError) as exc:
            raise ValueError("attributes must be JSON serializable") from exc
        if len(encoded.encode()) > MAX_ATTRIBUTES_BYTES:
            raise ValueError(f"attributes larger than {MAX_ATTRIBUTES_BYTES} bytes")
        if _depth(v) > MAX_ATTRIBUTES_DEPTH:
            raise ValueError(f"attributes nested deeper than {MAX_ATTRIBUTES_DEPTH} levels")
        if "\\u0000" in encoded:
            raise ValueError("attributes must not contain NUL characters")
        return v


class LogBatchIn(BaseModel):
    """Batch envelope. The maximum size is enforced by the endpoint (it is configurable)."""

    model_config = ConfigDict(extra="forbid")

    events: list[LogEventIn] = Field(min_length=1)


class IngestResponse(BaseModel):
    accepted: int
    event_ids: list[UUID]


class QueueMessage(BaseModel):
    """What travels through RabbitMQ. The service identity is resolved by the API."""

    service_id: UUID
    service_name: str
    received_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    request_id: str | None = None
    event: LogEventIn


# ---- Admin API -----------------------------------------------------------------------------

ServiceName = Annotated[str, Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._-]+$")]


class ServiceCreate(BaseModel):
    name: ServiceName


class ServiceOut(BaseModel):
    id: UUID
    name: str
    key_prefix: str
    created_at: datetime
    revoked_at: datetime | None


class ServiceCreated(ServiceOut):
    api_key: str


class RuleIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=100)
    service_id: UUID | None = None
    min_level: Level = Level.ERROR
    threshold: int = Field(ge=1, le=1_000_000)
    window_seconds: int = Field(ge=1, le=86_400)
    cooldown_seconds: int = Field(ge=0, le=604_800)
    webhook_url: AnyHttpUrl
    enabled: bool = True


class RuleOut(BaseModel):
    id: UUID
    name: str
    service_id: UUID | None
    min_level: Level
    threshold: int
    window_seconds: int
    cooldown_seconds: int
    webhook_url: str
    enabled: bool
    created_at: datetime
    updated_at: datetime


class LogOut(BaseModel):
    id: int
    event_id: UUID
    service: str
    timestamp: datetime
    received_at: datetime
    level: Level
    message: str
    attributes: dict[str, Any] | None
    trace_id: str | None


class LogPage(BaseModel):
    items: list[LogOut]
    next_cursor: str | None


class AlertOut(BaseModel):
    id: UUID
    rule_id: UUID | None
    rule_name: str
    service: str | None
    fired_at: datetime
    event_count: int
    threshold: int
    window_seconds: int
    min_level: Level
    delivery_status: str
    delivery_attempts: int
    last_error: str | None
    delivered_at: datetime | None


class AlertPage(BaseModel):
    items: list[AlertOut]
    next_cursor: str | None
