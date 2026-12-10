from functools import lru_cache

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Runtime configuration, read from environment variables (or a local .env file)."""

    model_config = SettingsConfigDict(env_file=".env", extra="ignore")

    database_url: str = "postgresql+asyncpg://logstream:logstream@localhost:5443/logstream"
    amqp_url: str = "amqp://logstream:logstream@localhost:5673/"
    admin_token: SecretStr = Field(min_length=16)

    # Broker topology
    exchange_name: str = "logstream.events"
    queue_name: str = "logstream.ingest"
    dlx_name: str = "logstream.dlx"
    dlq_name: str = "logstream.ingest.dlq"

    # Ingestion limits
    max_body_bytes: int = 2 * 1024 * 1024
    max_batch_size: int = 500
    publish_timeout_seconds: float = 5.0

    # Worker
    worker_prefetch: int = 20
    worker_max_attempts: int = 4
    worker_retry_base_delay: float = 0.5
    worker_requeue_delay: float = 2.0
    worker_metrics_port: int = 9100

    # Webhook delivery
    webhook_timeout_seconds: float = 5.0
    webhook_max_attempts: int = 3
    webhook_retry_base_delay: float = 0.5

    # API server
    api_host: str = "0.0.0.0"  # noqa: S104
    api_port: int = 8000
    log_level: str = "INFO"


@lru_cache
def get_settings() -> Settings:
    return Settings()
