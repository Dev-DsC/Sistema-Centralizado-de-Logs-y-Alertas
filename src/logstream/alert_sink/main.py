"""Tiny webhook receiver for demos: logs every alert it gets and lists them at GET /received."""

import logging
from typing import Any

import uvicorn
from fastapi import FastAPI

from logstream.core.logging import configure_logging

log = logging.getLogger("alert-sink")
RECEIVED: list[dict[str, Any]] = []

app = FastAPI(title="alert-sink")


@app.post("/webhook")
async def webhook(payload: dict[str, Any]) -> dict[str, str]:
    RECEIVED.append(payload)
    log.info("ALERT RECEIVED", extra={"alert": payload})
    return {"status": "received"}


@app.get("/received")
async def received() -> list[dict[str, Any]]:
    return RECEIVED


@app.get("/health")
async def health() -> dict[str, str]:
    return {"status": "ok"}


def main() -> None:
    configure_logging("INFO")
    uvicorn.run(app, host="0.0.0.0", port=8011, log_config=None, access_log=False)  # noqa: S104


if __name__ == "__main__":
    main()
