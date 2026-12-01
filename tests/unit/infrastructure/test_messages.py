import json
import uuid
from datetime import timedelta, timezone

import aio_pika
import pytest
from aio_pika.exceptions import AMQPConnectionError

from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.events import CrawlCompleted, CrawlRequested
from job_ingestor.domain.posting import Posting, PostingRef
from job_ingestor.domain.result import Err, Ok
from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.infrastructure.rabbitmq.messages import (
    crawl_requested,
    job_discovered,
    parse_crawl_requested,
    parse_job_discovered,
    source_crawled,
)
from job_ingestor.infrastructure.rabbitmq.publisher import AmqpEventPublisher
from job_ingestor.infrastructure.rabbitmq.topology import Exchanges
from tests.unit.adapters.support import make_source
from tests.unit.fakes import NOW

POSTING = Posting("7", "https://x/7", "Dev", "Employer", "Brno", "<p>x</p>")


def test_job_discovered_matches_jobmatcher_raw_posting() -> None:
    message = job_discovered(make_source(SourceKind.GREENHOUSE, "jamf"), POSTING, NOW)
    assert message.routing_key == "job.discovered"
    body = json.loads(message.body)
    assert uuid.UUID(body.pop("event_id")) == uuid.UUID(message.message_id or "")
    assert body == {
        "schema_version": 1,
        "crawled_at": "2026-11-25T12:00:00+00:00",
        "kind": "greenhouse",
        "company": "Employer",
        "source": "jamf",
        "external_id": "7",
        "url": "https://x/7",
        "title": "Dev",
        "location": "Brno",
        "description_html": "<p>x</p>",
    }


def test_job_discovered_sends_the_adapters_company_for_ats_kinds_too() -> None:
    """R-26: ATS kinds used to send the source slug, dropping the employer's name that
    Workable, Recruitee, Greenhouse, SmartRecruiters and Breezy give."""
    source = make_source(SourceKind.WORKABLE, "huggingface")
    body = json.loads(job_discovered(source, POSTING, NOW).body)
    assert (body["company"], body["source"]) == ("Employer", "huggingface")


def test_job_discovered_keeps_employer_and_source_key_for_aggregators() -> None:
    source = make_source(SourceKind.JOBSCZ, "python-brno", SourceSettings(source_key="jobs.cz"))
    body = json.loads(job_discovered(source, POSTING, NOW).body)
    assert (body["company"], body["source"]) == ("Employer", "jobs.cz")


def test_source_crawled_carries_ids_and_completeness() -> None:
    event = CrawlCompleted(SourceKind.LEVER, "acme", "acme", ("1", "2"), False, NOW)
    message = source_crawled(event)
    assert message.routing_key == "source.crawled"
    body = json.loads(message.body)
    assert uuid.UUID(body.pop("event_id")) == uuid.UUID(message.message_id or "")
    assert body == {
        "schema_version": 1,
        "crawled_at": NOW.isoformat(),
        "kind": "lever",
        "source": "acme",
        "scope": "acme",
        "external_ids": ["1", "2"],
        "complete": False,
    }


def test_source_crawled_keeps_the_shared_key_as_source_and_the_slug_as_scope() -> None:
    event = CrawlCompleted(SourceKind.JOBSCZ, "jobs.cz", "lekar-brno", ("1",), True, NOW)
    body = json.loads(source_crawled(event).body)
    assert (body["source"], body["scope"]) == ("jobs.cz", "lekar-brno")


def test_every_event_gets_its_own_id() -> None:
    source = make_source(SourceKind.LEVER)
    ids = {json.loads(job_discovered(source, POSTING, NOW).body)["event_id"] for _ in range(3)}
    assert len(ids) == 3


def test_crawled_at_is_written_in_utc() -> None:
    prague = NOW.astimezone(timezone(timedelta(hours=1)))
    body = json.loads(job_discovered(make_source(SourceKind.LEVER), POSTING, prague).body)
    assert body["crawled_at"] == "2026-11-25T12:00:00+00:00"


def test_crawl_requested_round_trips() -> None:
    event = CrawlRequested(5, lease_token=12, requested_at=NOW)
    body = json.loads(crawl_requested(event).body)
    assert body == {"source_id": 5, "lease_token": 12, "requested_at": "2026-11-25T12:00:00+00:00"}
    assert parse_crawl_requested(crawl_requested(event).body) == Ok(event)


def test_crawl_request_from_before_lease_tokens_has_token_zero() -> None:
    assert parse_crawl_requested(b'{"source_id": 5}') == Ok(CrawlRequested(5, 0, None))


def test_parse_crawl_requested_rejects_bad_payloads() -> None:
    for body in (
        b"not json",
        b"[]",
        b'{"source_id": "5"}',
        b'{"source_id": true}',
        b"[" * 100_000,
        b'{"source_id": 5, "lease_token": "1"}',
        b'{"source_id": 5, "lease_token": false}',
        b'{"source_id": 5, "requested_at": 1764072000}',
        b'{"source_id": 5, "requested_at": "yesterday"}',
        b'{"source_id": 5, "requested_at": "2026-11-25T12:00:00"}',
    ):
        result = parse_crawl_requested(body)
        assert isinstance(result, Err)
        assert isinstance(result.error, ParseFailed)


class RecordingExchange:
    def __init__(self, fail: bool = False) -> None:
        self.sent: list[tuple[str, bytes]] = []
        self.message_ids: list[str | None] = []
        self.fail = fail

    async def publish(self, message: aio_pika.Message, routing_key: str) -> object:
        if self.fail:
            raise AMQPConnectionError("closed")
        self.sent.append((routing_key, message.body))
        self.message_ids.append(message.message_id)
        return None


async def test_publisher_sends_postings_to_jobs_exchange() -> None:
    jobs, ingestor = RecordingExchange(), RecordingExchange()
    publisher = AmqpEventPublisher(Exchanges(jobs, ingestor))
    result = await publisher.publish_postings(
        make_source(SourceKind.LEVER), (POSTING, POSTING), NOW
    )
    assert result == Ok(None)
    assert [key for key, _ in jobs.sent] == ["job.discovered", "job.discovered"]
    assert all(jobs.message_ids) and len(set(jobs.message_ids)) == 2
    assert not ingestor.sent


async def test_publisher_sends_crawl_requests_to_ingestor_exchange() -> None:
    jobs, ingestor = RecordingExchange(), RecordingExchange()
    await AmqpEventPublisher(Exchanges(jobs, ingestor)).publish_crawl_requested(CrawlRequested(1))
    assert [key for key, _ in ingestor.sent] == ["crawl.requested"]


async def test_publisher_converts_broker_errors_to_publish_failed() -> None:
    publisher = AmqpEventPublisher(Exchanges(RecordingExchange(fail=True), RecordingExchange()))
    result = await publisher.publish_postings(make_source(SourceKind.LEVER), (POSTING,), NOW)
    assert isinstance(result, Err)
    assert "AMQPConnectionError" in result.error.reason


def test_job_discovered_body_names_its_posting() -> None:
    source = make_source(SourceKind.JOBSCZ, "lekar-brno", SourceSettings(source_key="jobs.cz"))
    body = job_discovered(source, POSTING, NOW).body

    assert parse_job_discovered(body) == Ok(PostingRef(SourceKind.JOBSCZ, "jobs.cz", "7"))


@pytest.mark.parametrize(
    "body",
    [
        b"not json",
        b"[]",
        b'{"kind": "jobscz", "source": "jobs.cz"}',
        b'{"kind": "jobscz", "source": "jobs.cz", "external_id": 7}',
        b'{"kind": "monster", "source": "jobs.cz", "external_id": "7"}',
    ],
)
def test_job_discovered_body_without_a_posting_is_a_parse_failure(body: bytes) -> None:
    parsed = parse_job_discovered(body)
    assert isinstance(parsed, Err) and isinstance(parsed.error, ParseFailed)
