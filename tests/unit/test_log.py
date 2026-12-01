import json
import logging
import sys
import threading
from collections.abc import Iterator

import pytest

from job_ingestor.log import JsonFormatter, get_logger, start_logging, stop_logging


def record(message: str, *args: object) -> logging.LogRecord:
    return logging.LogRecord(
        "job_ingestor.crawler", logging.WARNING, __file__, 1, message, args, None
    )


@pytest.fixture
def logging_restored() -> Iterator[logging.Logger]:
    root = logging.getLogger()
    level, handlers = root.level, root.handlers[:]
    yield root
    stop_logging()
    root.setLevel(level)
    root.handlers[:] = handlers


def test_json_formatter_writes_one_object_per_record() -> None:
    entry = json.loads(JsonFormatter().format(record("source %d failed", 7)))
    assert entry["level"] == "WARNING"
    assert entry["logger"] == "job_ingestor.crawler"
    assert entry["message"] == "source 7 failed"
    assert entry["ts"].endswith("+00:00")


def test_json_formatter_includes_exception() -> None:
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        failed = logging.LogRecord("x", logging.ERROR, __file__, 1, "crashed", (), sys.exc_info())
    entry = json.loads(JsonFormatter().format(failed))
    assert "RuntimeError: boom" in entry["exception"]


def test_start_logging_quiets_library_loggers(logging_restored: logging.Logger) -> None:
    start_logging("DEBUG", "json")
    assert logging.getLogger("httpx").level == logging.WARNING
    assert logging_restored.level == logging.DEBUG


def test_start_logging_writes_json_from_another_thread(
    logging_restored: logging.Logger, capsys: pytest.CaptureFixture[str]
) -> None:
    start_logging("INFO", "json")
    try:
        raise RuntimeError("boom")
    except RuntimeError:
        get_logger("job_ingestor.test").exception("crashed %d", 3)
    stop_logging()
    entry = json.loads(capsys.readouterr().err.strip().splitlines()[-1])
    assert entry["message"] == "crashed 3"
    assert entry["logger"] == "job_ingestor.test"
    assert "RuntimeError: boom" in entry["exception"]


def test_stop_logging_flushes_and_ends_the_listener_thread(
    logging_restored: logging.Logger, capsys: pytest.CaptureFixture[str]
) -> None:
    start_logging("INFO", "text")
    for number in range(50):
        get_logger("job_ingestor.test").info("line %d", number)
    stop_logging()
    assert "line 49" in capsys.readouterr().err
    assert not any(t.name.startswith("Thread") and t.daemon for t in threading.enumerate())


def test_start_logging_twice_keeps_a_single_handler(logging_restored: logging.Logger) -> None:
    before = len(logging_restored.handlers)
    start_logging("INFO")
    start_logging("INFO")
    assert len(logging_restored.handlers) == before + 1
