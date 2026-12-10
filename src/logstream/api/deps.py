from collections.abc import AsyncGenerator
from dataclasses import dataclass
from typing import Annotated
from uuid import UUID

from fastapi import Depends, Header, HTTPException, Request, status
from sqlalchemy.ext.asyncio import AsyncSession

from logstream.api.metrics import EVENTS_REJECTED
from logstream.core.config import Settings
from logstream.core.security import parse_bearer, tokens_equal
from logstream.db.repositories import ServiceRepository


@dataclass(frozen=True, slots=True)
class AuthedService:
    id: UUID
    name: str


def get_settings_dep(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


async def get_session(request: Request) -> AsyncGenerator[AsyncSession]:
    async with request.app.state.session_factory() as session, session.begin():
        yield session


SessionDep = Annotated[AsyncSession, Depends(get_session)]
SettingsDep = Annotated[Settings, Depends(get_settings_dep)]


def _unauthorized(detail: str = "invalid or missing credentials") -> HTTPException:
    return HTTPException(
        status.HTTP_401_UNAUTHORIZED, detail, headers={"WWW-Authenticate": "Bearer"}
    )


async def authenticate_service(
    request: Request, authorization: Annotated[str | None, Header()] = None
) -> AuthedService:
    key = parse_bearer(authorization)
    if key is None:
        EVENTS_REJECTED.labels("unauthorized").inc()
        raise _unauthorized()
    async with request.app.state.session_factory() as session:
        service = await ServiceRepository(session).authenticate(key)
    if service is None:
        EVENTS_REJECTED.labels("unauthorized").inc()
        raise _unauthorized()
    return AuthedService(id=service.id, name=service.name)


async def require_admin(
    settings: SettingsDep, authorization: Annotated[str | None, Header()] = None
) -> None:
    token = parse_bearer(authorization)
    if token is None or not tokens_equal(token, settings.admin_token.get_secret_value()):
        raise _unauthorized()


ServiceDep = Annotated[AuthedService, Depends(authenticate_service)]
AdminDep = Depends(require_admin)
