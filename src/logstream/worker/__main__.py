import asyncio
import logging
import signal

from prometheus_client import start_http_server

from logstream.core.config import get_settings
from logstream.core.logging import configure_logging
from logstream.worker.processor import Worker

log = logging.getLogger("logstream.worker")


async def run() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    start_http_server(settings.worker_metrics_port)

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)

    worker = Worker(settings)
    for attempt in range(1, 16):
        try:
            await worker.start()
            break
        except Exception as exc:
            log.warning("startup failed", extra={"attempt": attempt, "error": str(exc)})
            if attempt == 15:
                raise
            await asyncio.sleep(2)

    await stop.wait()
    log.info("shutdown signal received")
    await worker.stop()


if __name__ == "__main__":
    asyncio.run(run())
