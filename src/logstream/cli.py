"""Operational commands. `python -m logstream.cli seed` creates a demo service, key and rule."""

import argparse
import asyncio
import os

from logstream.core.config import get_settings
from logstream.core.schemas import RuleIn
from logstream.core.security import generate_api_key, key_display_prefix
from logstream.db.repositories import RuleRepository, ServiceRepository
from logstream.db.session import create_engine, create_session_factory

DEMO_SERVICE = "demo-service"
DEMO_RULE = "demo-error-burst"


async def seed(rotate: bool, webhook_url: str) -> None:
    engine = create_engine(get_settings().database_url)
    factory = create_session_factory(engine)
    try:
        async with factory() as session, session.begin():
            services = ServiceRepository(session)
            existing = await services.get_active_by_name(DEMO_SERVICE)
            if existing and rotate:
                await services.revoke(existing.id)
                existing = None
            if existing is None:
                key = generate_api_key()
                existing = await services.create(DEMO_SERVICE, key, key_display_prefix(key))
                print(f"service '{DEMO_SERVICE}' created")
                print(f"API key (shown once): {key}")
            else:
                print(
                    f"service '{DEMO_SERVICE}' already exists (key shown at creation; "
                    "use --rotate for a new one)"
                )
            rules = RuleRepository(session)
            existing_rule = await rules.get_by_name(DEMO_RULE)
            if existing_rule is None:
                await rules.create(
                    RuleIn.model_validate(
                        {
                            "name": DEMO_RULE,
                            "service_id": existing.id,
                            "min_level": "ERROR",
                            "threshold": 20,
                            "window_seconds": 60,
                            "cooldown_seconds": 120,
                            "webhook_url": webhook_url,
                        }
                    )
                )
                print(f"rule '{DEMO_RULE}' created: >= 20 ERROR events in 60s, cooldown 120s")
            else:
                existing_rule.service_id = existing.id  # follow a rotated service
                print(f"rule '{DEMO_RULE}' already exists")
    finally:
        await engine.dispose()


def main() -> None:
    parser = argparse.ArgumentParser(prog="logstream.cli")
    sub = parser.add_subparsers(dest="command", required=True)
    seed_cmd = sub.add_parser("seed", help="create a demo service, API key and alert rule")
    seed_cmd.add_argument("--rotate", action="store_true", help="replace the demo key")
    seed_cmd.add_argument(
        "--webhook-url",
        default=os.environ.get("DEMO_WEBHOOK_URL", "http://alert-sink:8011/webhook"),
    )
    args = parser.parse_args()
    if args.command == "seed":
        asyncio.run(seed(args.rotate, args.webhook_url))


if __name__ == "__main__":
    main()
