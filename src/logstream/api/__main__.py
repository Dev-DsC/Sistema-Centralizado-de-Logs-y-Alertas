import uvicorn

from logstream.api.app import create_app_from_env
from logstream.core.config import get_settings


def main() -> None:
    settings = get_settings()
    uvicorn.run(
        create_app_from_env(),
        host=settings.api_host,
        port=settings.api_port,
        log_config=None,
        access_log=False,
    )


if __name__ == "__main__":
    main()
