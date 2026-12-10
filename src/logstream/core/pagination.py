import base64
import json
from datetime import datetime
from uuid import UUID


class InvalidCursorError(ValueError):
    pass


def encode_cursor(ts: datetime, ident: int | str | UUID) -> str:
    raw = json.dumps([ts.isoformat(), str(ident)], separators=(",", ":")).encode()
    return base64.urlsafe_b64encode(raw).decode().rstrip("=")


def decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        padded = cursor + "=" * (-len(cursor) % 4)
        ts_raw, ident = json.loads(base64.urlsafe_b64decode(padded))
        ts = datetime.fromisoformat(ts_raw)
        if ts.tzinfo is None or not isinstance(ident, str):
            raise ValueError
        return ts, ident
    except (ValueError, TypeError, json.JSONDecodeError) as exc:
        raise InvalidCursorError("invalid cursor") from exc
