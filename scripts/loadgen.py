"""Send a steady stream of mixed-level log events to LogStream.

Example (the demo rule fires at 20 ERROR+ events within 60 seconds):

    uv run python scripts/loadgen.py --api-key lsk_... --rate 50 --duration 10
"""

import argparse
import asyncio
import os
import random
import time
from datetime import UTC, datetime
from typing import Any

import httpx

LEVELS = ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]
MESSAGES = {
    "DEBUG": "cache lookup",
    "INFO": "request handled",
    "WARNING": "slow query",
    "ERROR": "payment provider timeout",
    "CRITICAL": "database connection pool exhausted",
}


def make_event(error_ratio: float) -> dict[str, Any]:
    if random.random() < error_ratio:
        level = random.choice(["ERROR", "ERROR", "CRITICAL"])
    else:
        level = random.choice(LEVELS[:3])
    return {
        "timestamp": datetime.now(UTC).isoformat(),
        "level": level,
        "message": f"{MESSAGES[level]} #{random.randint(1, 9999)}",
        "attributes": {"host": f"web-{random.randint(1, 4)}", "latency_ms": random.randint(1, 900)},
    }


async def run(args: argparse.Namespace) -> None:
    headers = {"Authorization": f"Bearer {args.api_key}"}
    sent = failed = 0
    started = time.monotonic()
    async with httpx.AsyncClient(base_url=args.url, headers=headers, timeout=10) as client:
        while (elapsed := time.monotonic() - started) < args.duration:
            tick = time.monotonic()
            remaining = args.rate
            while remaining > 0:
                size = min(remaining, args.batch_size)
                events = [make_event(args.error_ratio) for _ in range(size)]
                resp = await client.post("/v1/logs/batch", json={"events": events})
                if resp.status_code == 202:
                    sent += size
                else:
                    failed += size
                    print(f"batch rejected: HTTP {resp.status_code} {resp.text[:200]}")
                remaining -= size
            await asyncio.sleep(max(0.0, 1.0 - (time.monotonic() - tick)))
            print(f"t={elapsed:5.1f}s sent={sent} failed={failed}")
    print(f"done: sent={sent} failed={failed}")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--url", default=os.environ.get("LOGSTREAM_URL", "http://localhost:8010"))
    parser.add_argument("--api-key", default=os.environ.get("LOGSTREAM_API_KEY"))
    parser.add_argument("--rate", type=int, default=50, help="events per second")
    parser.add_argument("--duration", type=float, default=10, help="seconds")
    parser.add_argument("--error-ratio", type=float, default=0.3, help="share of ERROR/CRITICAL")
    parser.add_argument("--batch-size", type=int, default=100)
    args = parser.parse_args()
    if not args.api_key:
        parser.error("--api-key or LOGSTREAM_API_KEY is required")
    asyncio.run(run(args))


if __name__ == "__main__":
    main()
