import atexit
import json
import logging
import queue
import sys
from datetime import UTC, datetime
from logging.handlers import QueueHandler, QueueListener
from typing import Literal

type LogFormat = Literal["text", "json"]

TEXT_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
QUIET_LOGGERS = ("httpx", "aio_pika", "aiormq")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry: dict[str, object] = {
            "ts": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            entry["exception"] = self.formatException(record.exc_info)
        return json.dumps(entry, ensure_ascii=False)


class _QueueingHandler(QueueHandler):
    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        # Arguments are rendered here, in the logging thread, so a mutable one is not read later;
        # exc_info stays, so the listener's formatter still decides how to show it.
        record.msg = record.getMessage()
        record.args = None
        return record


_listener: QueueListener | None = None
_handler: logging.Handler | None = None


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)


def start_logging(level: str, log_format: LogFormat = "text") -> None:
    """Records go to a queue; a listener thread formats and writes them, so a slow stderr
    never blocks the event loop. Replaces an earlier call's setup."""
    global _listener, _handler
    stop_logging()
    output = logging.StreamHandler(sys.stderr)
    output.setFormatter(JsonFormatter() if log_format == "json" else logging.Formatter(TEXT_FORMAT))
    records: queue.SimpleQueue[logging.LogRecord] = queue.SimpleQueue()
    _handler = _QueueingHandler(records)
    _listener = QueueListener(records, output)
    root = logging.getLogger()
    root.setLevel(level)
    root.addHandler(_handler)
    _listener.start()
    for name in QUIET_LOGGERS:
        logging.getLogger(name).setLevel(logging.WARNING)


def stop_logging() -> None:
    """Writes what is still queued, then stops the listener thread."""
    global _listener, _handler
    if _handler is not None:
        logging.getLogger().removeHandler(_handler)
        _handler = None
    if _listener is not None:
        _listener.stop()
        _listener = None


atexit.register(stop_logging)
