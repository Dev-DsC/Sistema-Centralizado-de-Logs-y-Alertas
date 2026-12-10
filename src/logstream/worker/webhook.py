import asyncio
import logging
import random
from typing import Any

import httpx

from logstream.core.config import Settings
from logstream.core.levels import level_from_number
from logstream.core.rules import FiredAlert
from logstream.db.repositories import AlertRepo
from logstream.worker.metrics import WEBHOOKS

log = logging.getLogger(__name__)


def build_payload(alert: FiredAlert) -> dict[str, Any]:
    rule = alert.rule
    return {
        "alert_id": str(alert.id),
        "rule_id": str(rule.id),
        "rule_name": rule.name,
        "service": alert.service_name,
        "min_level": level_from_number(rule.min_level).value,
        "event_count": alert.event_count,
        "threshold": rule.threshold,
        "window_seconds": rule.window_seconds,
        "fired_at": alert.fired_at.isoformat(),
    }


class WebhookDelivery:
    """POSTs the alert as JSON with a timeout and bounded retries, then records the outcome."""

    def __init__(self, settings: Settings, client: httpx.AsyncClient, alerts: AlertRepo) -> None:
        self._settings = settings
        self._client = client
        self._alerts = alerts

    async def deliver(self, alert: FiredAlert) -> bool:
        payload = build_payload(alert)
        attempts = 0
        error: str | None = None
        delivered = False
        for attempt in range(1, self._settings.webhook_max_attempts + 1):
            attempts = attempt
            try:
                resp = await self._client.post(
                    alert.rule.webhook_url,
                    json=payload,
                    timeout=self._settings.webhook_timeout_seconds,
                )
                if resp.is_success:
                    delivered, error = True, None
                    break
                error = f"HTTP {resp.status_code}"
            except httpx.HTTPError as exc:
                error = f"{exc.__class__.__name__}: {exc}"[:500]
            if attempt < self._settings.webhook_max_attempts:
                delay = self._settings.webhook_retry_base_delay * 2 ** (attempt - 1)
                await asyncio.sleep(delay + random.uniform(0, delay / 4))  # noqa: S311
        WEBHOOKS.labels("delivered" if delivered else "failed").inc()
        log.info(
            "webhook",
            extra={"alert_id": str(alert.id), "delivered": delivered, "attempts": attempts},
        )
        await self._alerts.record_delivery(
            alert.id, delivered=delivered, attempts=attempts, error=error
        )
        return delivered
