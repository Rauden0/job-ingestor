import asyncio
import gzip
import logging
from typing import cast

import pytest
from aio_pika.abc import AbstractIncomingMessage

from job_ingestor.application.crawling import (
    CrawlReport,
    CrawlSource,
    CrawlSourceError,
    PlanCrawls,
    PlanReport,
)
from job_ingestor.application.sources import RegisterSource
from job_ingestor.domain.errors import InvalidSourceConfig, PublishFailed, StorageFailed
from job_ingestor.domain.events import CrawlRequested
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import SourceDraft, SourceKind, SourceSettings
from job_ingestor.entrypoints.crawler import CrawlConsumer
from job_ingestor.entrypoints.planner import plan_once, plan_until
from job_ingestor.entrypoints.seed import parse_seed, seed
from job_ingestor.infrastructure.rabbitmq.messages import crawl_requested
from job_ingestor.infrastructure.rabbitmq.redelivery import DeadLetter, Redeliverer, Retry
from tests.defaults import RETRY_DELAYS_S
from tests.unit.fakes import (
    NOW,
    BrokenExchange,
    CapturingExchange,
    FakeIncomingMessage,
    FixedAdapters,
    FixedClock,
    InMemoryFingerprintStore,
    InMemorySourceRepository,
    RecordingPublisher,
    StubAdapter,
)

NO_REDELIVERY = Redeliverer(
    CapturingExchange(), CapturingExchange(), "ingestor.crawl.requested", RETRY_DELAYS_S
)


async def test_plan_once_returns_report() -> None:
    repository = InMemorySourceRepository()
    await repository.add(SourceDraft(SourceKind.LEVER, "a"), NOW)
    report = await plan_once(PlanCrawls(repository, RecordingPublisher(), FixedClock()), 10)
    assert report is not None and report.requested == 1


async def test_plan_once_logs_storage_failure(caplog: pytest.LogCaptureFixture) -> None:
    repository = InMemorySourceRepository(fail_with=StorageFailed("db down"))
    plan_crawls = PlanCrawls(repository, RecordingPublisher(), FixedClock())
    with caplog.at_level(logging.ERROR):
        assert await plan_once(plan_crawls, 10) is None
    assert "db down" in caplog.text


async def test_crawl_consumer_runs_crawl_for_valid_request() -> None:
    repository = InMemorySourceRepository()
    source = (await repository.add(SourceDraft(SourceKind.LEVER, "a"), NOW)).unwrap()
    publisher = RecordingPublisher()
    crawl_source = CrawlSource(
        repository,
        InMemoryFingerprintStore(),
        FixedAdapters({SourceKind.LEVER: StubAdapter(Ok(Listing((), complete=True)))}),
        publisher,
        FixedClock(),
    )
    body = crawl_requested(repository.lease(source.id)).body
    await CrawlConsumer(crawl_source, NO_REDELIVERY).crawl(body)
    assert len(publisher.completed) == 1


async def test_crawl_consumer_accepts_gzipped_request() -> None:
    repository = InMemorySourceRepository()
    source = (await repository.add(SourceDraft(SourceKind.LEVER, "a"), NOW)).unwrap()
    publisher = RecordingPublisher()
    crawl_source = CrawlSource(
        repository,
        InMemoryFingerprintStore(),
        FixedAdapters({SourceKind.LEVER: StubAdapter(Ok(Listing((), complete=True)))}),
        publisher,
        FixedClock(),
    )
    body = gzip.compress(crawl_requested(repository.lease(source.id)).body)
    await CrawlConsumer(crawl_source, NO_REDELIVERY).crawl(body, "gzip")
    assert len(publisher.completed) == 1


async def test_crawl_consumer_drops_malformed_message(caplog: pytest.LogCaptureFixture) -> None:
    crawl_source = CrawlSource(
        InMemorySourceRepository(),
        InMemoryFingerprintStore(),
        FixedAdapters({}),
        RecordingPublisher(),
        FixedClock(),
    )
    with caplog.at_level(logging.ERROR):
        outcome = await CrawlConsumer(crawl_source, NO_REDELIVERY).crawl(b"garbage")
    assert "malformed" in caplog.text
    assert isinstance(outcome, DeadLetter)


def crawl_source_with(
    adapters: FixedAdapters, publisher: RecordingPublisher
) -> tuple[CrawlSource, InMemorySourceRepository]:
    repository = InMemorySourceRepository()
    return CrawlSource(
        repository, InMemoryFingerprintStore(), adapters, publisher, FixedClock()
    ), repository


async def test_crawl_consumer_retries_when_publishing_fails() -> None:
    posting = Posting("1", "https://x/1", "Dev", "acme", None, "")
    adapters = FixedAdapters(
        {SourceKind.LEVER: StubAdapter(Ok(Listing((posting,), complete=True)))}
    )
    crawl_source, repository = crawl_source_with(
        adapters, RecordingPublisher(fail_with=PublishFailed("broker down"))
    )
    source = (await repository.add(SourceDraft(SourceKind.LEVER, "a"), NOW)).unwrap()

    outcome = await CrawlConsumer(crawl_source, NO_REDELIVERY).crawl(
        crawl_requested(repository.lease(source.id)).body
    )

    assert isinstance(outcome, Retry)
    assert "broker down" in outcome.reason


async def test_crawl_consumer_leaves_source_failures_to_the_schedule() -> None:
    crawl_source, repository = crawl_source_with(FixedAdapters({}), RecordingPublisher())
    source = (await repository.add(SourceDraft(SourceKind.LEVER, "a"), NOW)).unwrap()

    outcome = await CrawlConsumer(crawl_source, NO_REDELIVERY).crawl(
        crawl_requested(repository.lease(source.id)).body
    )

    assert outcome is None
    assert repository.sources[source.id].schedule.consecutive_failures == 1


async def test_crawl_consumer_acks_a_request_whose_lease_was_replaced(
    caplog: pytest.LogCaptureFixture,
) -> None:
    publisher = RecordingPublisher()
    adapters = FixedAdapters({SourceKind.LEVER: StubAdapter(Ok(Listing((), complete=True)))})
    crawl_source, repository = crawl_source_with(adapters, publisher)
    source = (await repository.add(SourceDraft(SourceKind.LEVER, "a"), NOW)).unwrap()
    stale = crawl_requested(repository.lease(source.id)).body
    repository.lease(source.id)

    with caplog.at_level(logging.INFO):
        outcome = await CrawlConsumer(crawl_source, NO_REDELIVERY).crawl(stale)

    assert outcome is None
    assert publisher.completed == []
    assert "is no longer out" in caplog.text


async def test_crawl_consumer_sends_malformed_request_to_dead_letter_queue() -> None:
    crawl_source, _ = crawl_source_with(FixedAdapters({}), RecordingPublisher())
    retry, dead_letter = CapturingExchange(), CapturingExchange()
    consumer = CrawlConsumer(
        crawl_source, Redeliverer(retry, dead_letter, "ingestor.crawl.requested", RETRY_DELAYS_S)
    )
    message = FakeIncomingMessage(b"garbage")

    await consumer.handle(cast(AbstractIncomingMessage, message))

    assert message.settled == "ack"
    assert [key for key, _ in dead_letter.sent] == ["ingestor.crawl.requested.dlq"]
    assert retry.sent == []


async def test_crawl_consumer_keeps_request_queued_when_redelivery_fails() -> None:
    crawl_source, _ = crawl_source_with(FixedAdapters({}), RecordingPublisher())
    broken = Redeliverer(
        BrokenExchange(), BrokenExchange(), "ingestor.crawl.requested", RETRY_DELAYS_S
    )
    message = FakeIncomingMessage(b"garbage")

    await CrawlConsumer(crawl_source, broken).handle(cast(AbstractIncomingMessage, message))

    assert message.settled == "nack requeue=True"


class CrashingCrawl(CrawlSource):
    async def execute(self, request: CrawlRequested) -> Result[CrawlReport, CrawlSourceError]:
        raise RuntimeError("bug")


async def test_crawl_consumer_retries_a_crash() -> None:
    _, repository = crawl_source_with(FixedAdapters({}), RecordingPublisher())
    crashing = CrashingCrawl(
        repository,
        InMemoryFingerprintStore(),
        FixedAdapters({}),
        RecordingPublisher(),
        FixedClock(),
    )
    retry = CapturingExchange()
    consumer = CrawlConsumer(crashing, Redeliverer(retry, CapturingExchange(), "q", RETRY_DELAYS_S))
    message = FakeIncomingMessage(b'{"source_id": 1}')

    await consumer.handle(cast(AbstractIncomingMessage, message))

    assert message.settled == "ack"
    assert retry.sent[0][1].headers["x-error"] == "RuntimeError: bug"


SEED = """
sources:
  - kind: greenhouse
    slug: jamf
    settings: {location_filter: "brno|czech"}
  - kind: jobscz
    slug: python-brno
    settings: {source_key: jobs.cz, search_text: python, locality: brno, max_pages: 3}
    crawl_interval_s: 3600
"""


def test_parse_seed_reads_sources() -> None:
    drafts = parse_seed(SEED)
    assert drafts
    jamf, jobs = drafts.value
    assert jamf.settings == SourceSettings(location_filter="brno|czech")
    assert jobs.settings.source_key == "jobs.cz"
    assert jobs.crawl_interval.total_seconds() == 3600


@pytest.mark.parametrize("text", ["sources: {}", "sources:\n  - kind: nope\n    slug: x", "a: ["])
def test_parse_seed_rejects_invalid_files(text: str) -> None:
    result = parse_seed(text)
    assert isinstance(result, Err)
    assert isinstance(result.error, InvalidSourceConfig)


async def test_seed_registers_new_and_skips_existing() -> None:
    repository = InMemorySourceRepository()
    register = RegisterSource(repository, FixedClock())
    drafts = parse_seed(SEED).unwrap()
    await seed(register, drafts[:1])
    report = await seed(register, drafts)
    assert [s.slug for s in report.registered] == ["python-brno"]
    assert len(report.skipped) == 1


class CrashingOncePlan(PlanCrawls):
    def __init__(self, stop: asyncio.Event) -> None:
        self.stop = stop
        self.rounds = 0

    async def execute(self, limit: int) -> Result[PlanReport, StorageFailed]:
        self.rounds += 1
        if self.rounds == 1:
            raise RuntimeError("bug")
        self.stop.set()
        return Ok(PlanReport(0, ()))


async def test_the_planner_logs_an_unexpected_error_and_plans_again(
    caplog: pytest.LogCaptureFixture,
) -> None:
    stop = asyncio.Event()
    plan_crawls = CrashingOncePlan(stop)

    async with asyncio.timeout(1):
        await plan_until(stop, plan_crawls, 10, 0.001)

    assert plan_crawls.rounds == 2
    assert "planning crashed" in caplog.text


async def test_crawl_consumer_acks_a_request_for_a_disabled_source_without_crawling(
    caplog: pytest.LogCaptureFixture,
) -> None:
    publisher = RecordingPublisher()
    adapters = FixedAdapters({SourceKind.LEVER: StubAdapter(Ok(Listing((), complete=True)))})
    crawl_source, repository = crawl_source_with(adapters, publisher)
    source = (await repository.add(SourceDraft(SourceKind.LEVER, "a"), NOW)).unwrap()
    body = crawl_requested(repository.lease(source.id)).body
    await repository.set_enabled(source.id, False)
    schedule = repository.sources[source.id].schedule

    with caplog.at_level(logging.INFO):
        outcome = await CrawlConsumer(crawl_source, NO_REDELIVERY).crawl(body)

    assert outcome is None
    assert publisher.completed == []
    assert repository.sources[source.id].schedule == schedule
    assert "it is disabled" in caplog.text
