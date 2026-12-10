from datetime import datetime
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, Response, status
from sqlalchemy.exc import IntegrityError

from logstream.api.deps import AdminDep, SessionDep
from logstream.core.levels import Level, level_from_number
from logstream.core.pagination import InvalidCursorError
from logstream.core.schemas import (
    AlertOut,
    AlertPage,
    LogOut,
    LogPage,
    RuleIn,
    RuleOut,
    ServiceCreate,
    ServiceCreated,
    ServiceOut,
)
from logstream.core.security import generate_api_key, key_display_prefix
from logstream.db.models import Alert, AlertRule, Service
from logstream.db.repositories import (
    AlertRepo,
    LogRepository,
    RuleRepository,
    ServiceRepository,
)

router = APIRouter(tags=["admin"], dependencies=[AdminDep])


def _service_out(s: Service) -> ServiceOut:
    return ServiceOut(
        id=s.id,
        name=s.name,
        key_prefix=s.key_prefix,
        created_at=s.created_at,
        revoked_at=s.revoked_at,
    )


def _rule_out(r: AlertRule) -> RuleOut:
    return RuleOut(
        id=r.id,
        name=r.name,
        service_id=r.service_id,
        min_level=level_from_number(r.min_level),
        threshold=r.threshold,
        window_seconds=r.window_seconds,
        cooldown_seconds=r.cooldown_seconds,
        webhook_url=r.webhook_url,
        enabled=r.enabled,
        created_at=r.created_at,
        updated_at=r.updated_at,
    )


def _alert_out(a: Alert) -> AlertOut:
    return AlertOut(
        id=a.id,
        rule_id=a.rule_id,
        rule_name=a.rule_name,
        service=a.service_name,
        fired_at=a.fired_at,
        event_count=a.event_count,
        threshold=a.threshold,
        window_seconds=a.window_seconds,
        min_level=level_from_number(a.min_level),
        delivery_status=a.delivery_status,
        delivery_attempts=a.delivery_attempts,
        last_error=a.last_error,
        delivered_at=a.delivered_at,
    )


# ---- Services ------------------------------------------------------------------------------


@router.post("/v1/admin/services", status_code=status.HTTP_201_CREATED)
async def create_service(body: ServiceCreate, session: SessionDep) -> ServiceCreated:
    repo = ServiceRepository(session)
    if await repo.get_active_by_name(body.name):
        raise HTTPException(status.HTTP_409_CONFLICT, "a service with this name already exists")
    key = generate_api_key()
    service = await repo.create(body.name, key, key_display_prefix(key))
    return ServiceCreated(**_service_out(service).model_dump(), api_key=key)


@router.get("/v1/admin/services")
async def list_services(session: SessionDep) -> list[ServiceOut]:
    return [_service_out(s) for s in await ServiceRepository(session).list()]


@router.post("/v1/admin/services/{service_id}/revoke")
async def revoke_service(service_id: UUID, session: SessionDep) -> ServiceOut:
    service = await ServiceRepository(session).revoke(service_id)
    if service is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "service not found")
    return _service_out(service)


# ---- Alert rules ---------------------------------------------------------------------------


@router.post("/v1/admin/rules", status_code=status.HTTP_201_CREATED)
async def create_rule(body: RuleIn, session: SessionDep) -> RuleOut:
    try:
        rule = await RuleRepository(session).create(body)
    except IntegrityError as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "unknown service_id") from exc
    return _rule_out(rule)


@router.get("/v1/admin/rules")
async def list_rules(session: SessionDep) -> list[RuleOut]:
    return [_rule_out(r) for r in await RuleRepository(session).list()]


@router.get("/v1/admin/rules/{rule_id}")
async def get_rule(rule_id: UUID, session: SessionDep) -> RuleOut:
    rule = await RuleRepository(session).get(rule_id)
    if rule is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "rule not found")
    return _rule_out(rule)


@router.put("/v1/admin/rules/{rule_id}")
async def update_rule(rule_id: UUID, body: RuleIn, session: SessionDep) -> RuleOut:
    try:
        rule = await RuleRepository(session).update(rule_id, body)
    except IntegrityError as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "unknown service_id") from exc
    if rule is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "rule not found")
    return _rule_out(rule)


@router.delete("/v1/admin/rules/{rule_id}", status_code=status.HTTP_204_NO_CONTENT)
async def delete_rule(rule_id: UUID, session: SessionDep) -> Response:
    if not await RuleRepository(session).delete(rule_id):
        raise HTTPException(status.HTTP_404_NOT_FOUND, "rule not found")
    return Response(status_code=status.HTTP_204_NO_CONTENT)


# ---- Query ---------------------------------------------------------------------------------


@router.get("/v1/logs")
async def query_logs(
    session: SessionDep,
    service: str | None = None,
    min_level: Level | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
    q: Annotated[
        str | None, Query(max_length=200, description="case-insensitive substring")
    ] = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    cursor: str | None = None,
) -> LogPage:
    for name, value in (("since", since), ("until", until)):
        if value is not None and value.tzinfo is None:
            raise HTTPException(
                status.HTTP_422_UNPROCESSABLE_CONTENT, f"{name} must include a timezone"
            )
    try:
        rows, next_cursor = await LogRepository(session).search(
            service=service,
            min_level=min_level.no if min_level else None,
            since=since,
            until=until,
            text=q,
            limit=limit,
            cursor=cursor,
        )
    except InvalidCursorError as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "invalid cursor") from exc
    items = [
        LogOut(
            id=ev.id,
            event_id=ev.event_id,
            service=name,
            timestamp=ev.timestamp,
            received_at=ev.received_at,
            level=level_from_number(ev.level),
            message=ev.message,
            attributes=ev.attributes,
            trace_id=ev.trace_id,
        )
        for ev, name in rows
    ]
    return LogPage(items=items, next_cursor=next_cursor)


@router.get("/v1/alerts")
async def list_alerts(
    session: SessionDep,
    rule_id: UUID | None = None,
    since: datetime | None = None,
    limit: Annotated[int, Query(ge=1, le=500)] = 50,
    cursor: str | None = None,
) -> AlertPage:
    if since is not None and since.tzinfo is None:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "since must include a timezone")
    try:
        rows, next_cursor = await AlertRepo.list_page(
            session, rule_id=rule_id, since=since, limit=limit, cursor=cursor
        )
    except (InvalidCursorError, ValueError) as exc:
        raise HTTPException(status.HTTP_422_UNPROCESSABLE_CONTENT, "invalid cursor") from exc
    return AlertPage(items=[_alert_out(a) for a in rows], next_cursor=next_cursor)
