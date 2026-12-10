from datetime import UTC, datetime

import pytest

from logstream.core.pagination import InvalidCursorError, decode_cursor, encode_cursor


def test_roundtrip() -> None:
    ts = datetime(2026, 3, 4, 5, 6, 7, 123456, tzinfo=UTC)
    cursor = encode_cursor(ts, 42)
    assert "=" not in cursor
    assert decode_cursor(cursor) == (ts, "42")


@pytest.mark.parametrize("bad", ["", "!!!", "e30", "WyJub3QtYS1kYXRlIiwgIjEiXQ"])
def test_invalid_cursors(bad: str) -> None:
    with pytest.raises(InvalidCursorError):
        decode_cursor(bad)


def test_naive_timestamp_rejected() -> None:
    cursor = encode_cursor(datetime(2026, 1, 1), 1)
    with pytest.raises(InvalidCursorError):
        decode_cursor(cursor)
