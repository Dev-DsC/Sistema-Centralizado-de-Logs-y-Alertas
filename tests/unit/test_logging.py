import json
import logging

from logstream.core.logging import JsonFormatter, request_id_var


def record(msg: str = "hello", **extra: object) -> logging.LogRecord:
    rec = logging.LogRecord("t", logging.WARNING, "f", 1, msg, (), None)
    for k, v in extra.items():
        setattr(rec, k, v)
    return rec


def test_json_output_with_extra_fields_and_request_id() -> None:
    token = request_id_var.set("req-1")
    try:
        data = json.loads(JsonFormatter().format(record(status=202)))
    finally:
        request_id_var.reset(token)
    assert data["msg"] == "hello"
    assert data["level"] == "WARNING"
    assert data["request_id"] == "req-1"
    assert data["status"] == 202
    assert data["ts"].endswith("+00:00")


def test_exception_is_included() -> None:
    try:
        raise ValueError("boom")
    except ValueError:
        import sys

        rec = record()
        rec.exc_info = sys.exc_info()
    assert "ValueError: boom" in json.loads(JsonFormatter().format(rec))["exc"]
