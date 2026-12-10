import asyncio
import time

from fastapi import APIRouter, HTTPException, Request, status

from logstream.api.deps import ServiceDep
from logstream.api.metrics import EVENTS_ACCEPTED, EVENTS_REJECTED, PUBLISH_SECONDS
from logstream.core.logging import request_id_var
from logstream.core.schemas import IngestResponse, LogBatchIn, LogEventIn, QueueMessage
from logstream.messaging import Publisher, PublishError

router = APIRouter(prefix="/v1/logs", tags=["ingestion"])


async def _publish_all(
    request: Request, service: ServiceDep, events: list[LogEventIn]
) -> IngestResponse:
    publisher: Publisher = request.app.state.publisher
    request_id = request_id_var.get()
    messages = [
        QueueMessage(
            service_id=service.id, service_name=service.name, request_id=request_id, event=e
        )
        for e in events
    ]
    started = time.perf_counter()
    try:
        await asyncio.gather(*(publisher.publish(m) for m in messages))
    except PublishError as exc:
        EVENTS_REJECTED.labels("broker_unavailable").inc(len(events))
        raise HTTPException(
            status.HTTP_503_SERVICE_UNAVAILABLE,
            "event broker unavailable, retry later",
            headers={"Retry-After": "5"},
        ) from exc
    finally:
        PUBLISH_SECONDS.observe(time.perf_counter() - started)
    EVENTS_ACCEPTED.labels(service.name).inc(len(events))
    return IngestResponse(accepted=len(events), event_ids=[e.event_id for e in events])


@router.post("", status_code=status.HTTP_202_ACCEPTED)
async def ingest_one(event: LogEventIn, request: Request, service: ServiceDep) -> IngestResponse:
    return await _publish_all(request, service, [event])


@router.post("/batch", status_code=status.HTTP_202_ACCEPTED)
async def ingest_batch(batch: LogBatchIn, request: Request, service: ServiceDep) -> IngestResponse:
    max_size = request.app.state.settings.max_batch_size
    if len(batch.events) > max_size:
        EVENTS_REJECTED.labels("batch_too_large").inc(len(batch.events))
        raise HTTPException(
            status.HTTP_422_UNPROCESSABLE_CONTENT, f"batch larger than {max_size} events"
        )
    return await _publish_all(request, service, batch.events)
