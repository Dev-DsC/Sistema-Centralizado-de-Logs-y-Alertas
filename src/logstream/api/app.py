import logging
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request, Response
from fastapi.exception_handlers import request_validation_exception_handler
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest
from sqlalchemy import text

from logstream import __version__
from logstream.api import admin, ingest
from logstream.api.metrics import EVENTS_REJECTED
from logstream.api.middleware import BodyLimitMiddleware, RequestIdMiddleware
from logstream.core.config import Settings, get_settings
from logstream.core.logging import configure_logging
from logstream.db.session import create_engine, create_session_factory
from logstream.messaging import AmqpPublisher, Publisher

log = logging.getLogger(__name__)


def create_app(settings: Settings | None = None, publisher: Publisher | None = None) -> FastAPI:
    settings = settings or get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        engine = create_engine(settings.database_url)
        pub = publisher or AmqpPublisher(settings)
        await pub.start()
        app.state.settings = settings
        app.state.engine = engine
        app.state.session_factory = create_session_factory(engine)
        app.state.publisher = pub
        log.info("api started")
        try:
            yield
        finally:
            await pub.close()
            await engine.dispose()
            log.info("api stopped")

    app = FastAPI(title="LogStream", version=__version__, lifespan=lifespan)
    app.add_middleware(BodyLimitMiddleware, max_bytes=settings.max_body_bytes)
    app.add_middleware(RequestIdMiddleware)
    app.include_router(ingest.router)
    app.include_router(admin.router)

    @app.exception_handler(RequestValidationError)
    async def validation_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
        if request.method == "POST" and request.url.path.startswith("/v1/logs"):
            EVENTS_REJECTED.labels("invalid").inc()
        return await request_validation_exception_handler(request, exc)

    @app.get("/health", tags=["ops"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get("/ready", tags=["ops"])
    async def ready(request: Request) -> JSONResponse:
        checks: dict[str, str] = {}
        try:
            async with request.app.state.session_factory() as session:
                await session.execute(text("SELECT 1"))
            checks["database"] = "ok"
        except Exception:
            log.exception("readiness: database check failed")
            checks["database"] = "unavailable"
        checks["broker"] = "ok" if request.app.state.publisher.is_ready() else "unavailable"
        ok = all(v == "ok" for v in checks.values())
        return JSONResponse(
            {"status": "ready" if ok else "not_ready", "checks": checks},
            status_code=200 if ok else 503,
        )

    @app.get("/metrics", tags=["ops"], include_in_schema=False)
    async def metrics() -> Response:
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    return app


def create_app_from_env() -> FastAPI:
    configure_logging(get_settings().log_level)
    return create_app()
