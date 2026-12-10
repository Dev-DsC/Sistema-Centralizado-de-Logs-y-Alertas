import pytest
from sqlalchemy.exc import DataError, IntegrityError, OperationalError

from logstream.worker.processor import TransientExhaustedError, is_transient, retry_transient


def test_classification() -> None:
    assert is_transient(OperationalError("s", {}, Exception("conn lost")))
    assert is_transient(ConnectionRefusedError())
    assert is_transient(TimeoutError())
    assert not is_transient(DataError("s", {}, Exception("bad data")))
    assert not is_transient(IntegrityError("s", {}, Exception("fk")))
    assert not is_transient(ValueError("x"))


async def test_retry_recovers_after_transient_failures() -> None:
    calls = 0

    async def op() -> str:
        nonlocal calls
        calls += 1
        if calls < 3:
            raise ConnectionRefusedError
        return "ok"

    assert await retry_transient(op, attempts=4, base_delay=0) == "ok"
    assert calls == 3


async def test_retry_gives_up() -> None:
    calls = 0

    async def op() -> str:
        nonlocal calls
        calls += 1
        raise TimeoutError

    with pytest.raises(TransientExhaustedError):
        await retry_transient(op, attempts=3, base_delay=0)
    assert calls == 3


async def test_permanent_errors_are_not_retried() -> None:
    calls = 0

    async def op() -> str:
        nonlocal calls
        calls += 1
        raise DataError("s", {}, Exception("bad"))

    with pytest.raises(DataError):
        await retry_transient(op, attempts=5, base_delay=0)
    assert calls == 1
