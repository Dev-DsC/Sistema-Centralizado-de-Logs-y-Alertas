import asyncio

import pytest
from alembic import command
from sqlalchemy.ext.asyncio import AsyncEngine

from logstream import cli
from logstream.core.config import get_settings
from tests.integration.conftest import ADMIN_TOKEN, DB_URL, alembic_config, count_rows


async def test_models_match_migrations() -> None:
    """`alembic check` fails if the ORM models drifted from the migration."""
    await asyncio.to_thread(command.check, alembic_config())


async def test_seed_is_idempotent_and_rotatable(
    engine: AsyncEngine, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("DATABASE_URL", DB_URL)
    monkeypatch.setenv("ADMIN_TOKEN", ADMIN_TOKEN)
    get_settings.cache_clear()
    try:
        await cli.seed(rotate=False, webhook_url="http://sink:8011/webhook")
        first = capsys.readouterr().out
        assert "API key (shown once): lsk_" in first
        assert await count_rows(engine, "services") == 1
        assert await count_rows(engine, "alert_rules") == 1

        await cli.seed(rotate=False, webhook_url="http://sink:8011/webhook")
        second = capsys.readouterr().out
        assert "already exists" in second
        assert await count_rows(engine, "services") == 1

        await cli.seed(rotate=True, webhook_url="http://sink:8011/webhook")
        assert "API key (shown once): lsk_" in capsys.readouterr().out
        assert await count_rows(engine, "services") == 2  # old one kept, revoked
    finally:
        get_settings.cache_clear()
