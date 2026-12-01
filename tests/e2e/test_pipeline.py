import asyncio
import html
import json
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager, suppress
from datetime import UTC, datetime, timedelta

import pytest
from aio_pika.abc import AbstractChannel
from dishka import AsyncContainer
from sqlalchemy.ext.asyncio import AsyncEngine

from job_ingestor.application.crawling import PlanCrawls
from job_ingestor.application.sources import RegisterSource, ScheduleCrawlNow
from job_ingestor.domain.errors import CrawlInProgress
from job_ingestor.domain.posting import Posting
from job_ingestor.domain.source import (
    CrawlSchedule,
    Source,
    SourceDraft,
    SourceKind,
    SourceSettings,
)
from job_ingestor.entrypoints.crawler import run_crawler
from job_ingestor.entrypoints.planner import plan_once
from job_ingestor.entrypoints.repeater import run_repeater
from job_ingestor.infrastructure.container import build_container
from job_ingestor.infrastructure.db.fingerprint_store import FingerprintStore
from job_ingestor.infrastructure.jobmatcher import LISTINGS_PATH, POSTINGS_PATH
from job_ingestor.infrastructure.rabbitmq.messages import REPEATER_POSTINGS_QUEUE, dead_letter_queue
from job_ingestor.infrastructure.rabbitmq.publisher import AmqpEventPublisher
from job_ingestor.infrastructure.rabbitmq.topology import Exchanges
from job_ingestor.infrastructure.settings import Settings
from tests.e2e.support import FIXTURES, FakeJobMatcher, RecordedSourcesProvider, running_jobmatcher

INGEST_TOKEN = "e2e-token"
NOW = datetime(2026, 11, 25, 12, tzinfo=UTC)
GREENHOUSE = json.loads((FIXTURES / "greenhouse_acme.json").read_text(encoding="utf-8"))


@pytest.fixture
async def jobmatcher() -> AsyncIterator[FakeJobMatcher]:
    async with running_jobmatcher() as matcher:
        yield matcher


@pytest.fixture
def settings(database_url: str, broker_url: str, jobmatcher: FakeJobMatcher) -> Settings:
    return Settings.model_validate(
        {
            "database_url": database_url,
            "amqp_url": broker_url,
            "jobmatcher_url": jobmatcher.url,
            "jobmatcher_ingest_token": INGEST_TOKEN,
            "host_min_interval_s": 0,
            "repeater_rate_per_s": 100,
            "repeater_concurrency": 2,
        }
    )


type Worker = Callable[[AsyncContainer], Coroutine[None, None, None]]


@asynccontextmanager
async def running(*workers: tuple[AsyncContainer, Worker]) -> AsyncIterator[None]:
    tasks: list[asyncio.Task[None]] = [
        asyncio.create_task(run(container)) for container, run in workers
    ]
    try:
        yield
    finally:
        for task in tasks:
            task.cancel()
        for task in tasks:
            with suppress(asyncio.CancelledError):
                await task


async def register(container: AsyncContainer) -> tuple[Source, ...]:
    register_source = await container.get(RegisterSource)
    drafts = (
        SourceDraft(SourceKind.GREENHOUSE, "acme"),
        SourceDraft(SourceKind.LEVER, "beta", SourceSettings(location_filter="brno")),
    )
    return tuple([(await register_source.execute(draft)).unwrap() for draft in drafts])


async def plan(container: AsyncContainer) -> int:
    report = await plan_once(await container.get(PlanCrawls), 10)
    assert report is not None
    return report.requested


async def crawl_now(schedule_now: ScheduleCrawlNow, source_id: int) -> None:
    """The listing can reach JobMatcher just before the crawler releases its lease."""
    for _ in range(50):
        requested = await schedule_now.execute(source_id)
        if requested:
            return
        assert isinstance(requested.error, CrawlInProgress), requested
        await asyncio.sleep(0.1)
    raise AssertionError(f"source {source_id} stayed leased")


async def test_postings_travel_from_sources_to_jobmatcher_once(
    engine: AsyncEngine,
    exchanges: Exchanges,
    jobmatcher: FakeJobMatcher,
    settings: Settings,
) -> None:
    api = build_container(settings, RecordedSourcesProvider())
    crawler = build_container(settings, RecordedSourcesProvider())
    repeater = build_container(settings)
    try:
        sources = await register(api)
        async with running((crawler, run_crawler), (repeater, run_repeater)):
            assert await plan(api) == 2
            await jobmatcher.wait_for(LISTINGS_PATH, 2)
            await jobmatcher.wait_for(POSTINGS_PATH, 3)
            first_postings = list(jobmatcher.bodies(POSTINGS_PATH))

            schedule_now = await api.get(ScheduleCrawlNow)
            for source in sources:
                await crawl_now(schedule_now, source.id)
            assert await plan(api) == 2
            await jobmatcher.wait_for(LISTINGS_PATH, 4)
            await asyncio.sleep(1.0)
    finally:
        for container in (api, crawler, repeater):
            await container.close()

    assert jobmatcher.bodies(POSTINGS_PATH) == first_postings
    by_id = {body["external_id"]: body for body in first_postings}
    assert set(by_id) == {"4012345", "4012399", "5c1f6a2e-3b2a-4d1e-9a51-0e1f2a3b4c5d"}

    senior = dict(by_id["4012345"])
    assert senior.pop("schema_version") == 1
    assert senior.pop("event_id")
    assert senior.pop("crawled_at")
    assert senior == {
        "kind": "greenhouse",
        "company": "acme",
        "source": "acme",
        "external_id": "4012345",
        "url": "https://boards.greenhouse.io/acme/jobs/4012345",
        "title": "Senior Backend Engineer",
        "location": "Brno, Czechia",
        "description_html": html.unescape(GREENHOUSE["jobs"][0]["content"]),
    }
    nurse = by_id["5c1f6a2e-3b2a-4d1e-9a51-0e1f2a3b4c5d"]
    assert nurse["kind"] == "lever"
    assert "Registered nurse" in nurse["description_html"]

    listings = {body["kind"]: body for body in jobmatcher.bodies(LISTINGS_PATH)}
    assert listings["lever"]["external_ids"] == ["5c1f6a2e-3b2a-4d1e-9a51-0e1f2a3b4c5d"]
    assert sorted(listings["greenhouse"]["external_ids"]) == ["4012345", "4012399"]
    assert all(body["complete"] for body in listings.values())
    assert {kind: body["scope"] for kind, body in listings.items()} == {
        "greenhouse": "acme",
        "lever": "beta",
    }
    assert all(r.headers.get("x-ingest-token") == INGEST_TOKEN for r in jobmatcher.received)
    assert all(r.headers.get("content-type") == "application/json" for r in jobmatcher.received)


async def queued(channel: AbstractChannel, queue_name: str) -> int:
    underlay = await channel.get_underlay_channel()
    declared = await underlay.queue_declare(queue_name, passive=True)
    return int(declared.message_count or 0)


async def test_refused_token_holds_events_until_jobmatcher_accepts_it(
    channel: AbstractChannel,
    exchanges: Exchanges,
    jobmatcher: FakeJobMatcher,
    settings: Settings,
) -> None:
    """A wrong ingest token stops forwarding instead of dead-lettering every event; once
    JobMatcher's /ingest/ready accepts the token again, the held event goes through."""
    jobmatcher.token = "rotated-token"
    repeater = build_container(settings.model_copy(update={"repeater_max_hold_s": 2.0}))
    source = Source(
        1,
        SourceKind.GREENHOUSE,
        "acme",
        SourceSettings(),
        timedelta(hours=6),
        True,
        CrawlSchedule(NOW),
    )
    posting = Posting("7", "https://x/7", "Dev", "Acme", "Brno", "<p>x</p>")
    try:
        async with running((repeater, run_repeater)):
            assert await AmqpEventPublisher(exchanges).publish_postings(source, (posting,), NOW)
            await jobmatcher.wait_until(lambda: jobmatcher.probes > 0)
            assert jobmatcher.refused == 1
            assert jobmatcher.received == []
            assert await queued(channel, dead_letter_queue(REPEATER_POSTINGS_QUEUE)) == 0

            jobmatcher.token = INGEST_TOKEN
            await jobmatcher.wait_for(POSTINGS_PATH, 1, timeout_s=60)
            # The fake records a body as it arrives, before its 202 goes out. Closing the
            # repeater at once would cut that response off and requeue the unacked event.
            await asyncio.sleep(1.0)
    finally:
        await repeater.close()

    [delivered] = jobmatcher.bodies(POSTINGS_PATH)
    assert delivered["external_id"] == "7"
    assert await queued(channel, dead_letter_queue(REPEATER_POSTINGS_QUEUE)) == 0
    assert await queued(channel, REPEATER_POSTINGS_QUEUE) == 0


async def forgotten(engine: AsyncEngine, source_id: int, external_id: str) -> None:
    store = FingerprintStore(engine)
    for _ in range(100):
        if external_id not in (await store.known(source_id)).unwrap():
            return
        await asyncio.sleep(0.1)
    raise AssertionError(f"fingerprint of {external_id} was not forgotten")


async def test_posting_jobmatcher_rejected_is_sent_again_by_the_next_crawl(
    engine: AsyncEngine,
    channel: AbstractChannel,
    exchanges: Exchanges,
    jobmatcher: FakeJobMatcher,
    settings: Settings,
) -> None:
    """A dead-lettered posting must not stay remembered as published (job-matcher R87)."""
    jobmatcher.reject_once = {"4012399"}
    api = build_container(settings, RecordedSourcesProvider())
    crawler = build_container(settings, RecordedSourcesProvider())
    repeater = build_container(settings)
    try:
        greenhouse, lever = await register(api)
        async with running((crawler, run_crawler), (repeater, run_repeater)):
            assert await plan(api) == 2
            await jobmatcher.wait_for(LISTINGS_PATH, 2)
            await jobmatcher.wait_for(POSTINGS_PATH, 2)
            await forgotten(engine, greenhouse.id, "4012399")

            schedule_now = await api.get(ScheduleCrawlNow)
            for source in (greenhouse, lever):
                await crawl_now(schedule_now, source.id)
            assert await plan(api) == 2
            await jobmatcher.wait_for(LISTINGS_PATH, 4)
            await jobmatcher.wait_for(POSTINGS_PATH, 3)
    finally:
        for container in (api, crawler, repeater):
            await container.close()

    assert jobmatcher.rejected == 1
    assert [body["external_id"] for body in jobmatcher.bodies(POSTINGS_PATH)[2:]] == ["4012399"]
    assert await queued(channel, dead_letter_queue(REPEATER_POSTINGS_QUEUE)) == 1
