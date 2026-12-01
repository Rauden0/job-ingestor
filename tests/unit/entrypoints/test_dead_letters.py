import gzip
from typing import cast

from aio_pika.abc import AbstractIncomingMessage

from job_ingestor.entrypoints.dead_letters import describe
from tests.unit.fakes import FakeIncomingMessage


def message(
    body: bytes, encoding: str | None, headers: dict[str, object]
) -> AbstractIncomingMessage:
    fake = FakeIncomingMessage(body, encoding)
    fake.headers = headers
    return cast(AbstractIncomingMessage, fake)


def test_describe_shows_failure_headers_and_unzipped_body() -> None:
    headers: dict[str, object] = {
        "x-attempt": 3,
        "x-error": b"JobMatcher 422: title missing",
        "x-failed-at": "2026-11-25T12:00:00+00:00",
    }
    text = describe(message(gzip.compress(b'{"source_id": 7}'), "gzip", headers))
    assert text == (
        '2026-11-25T12:00:00+00:00  attempt 3  JobMatcher 422: title missing\n    {"source_id": 7}'
    )


def test_describe_tolerates_missing_headers_and_broken_bodies() -> None:
    text = describe(message(b"not gzip", "gzip", {}))
    assert text.startswith("?  attempt ?  no error recorded\n    <")
