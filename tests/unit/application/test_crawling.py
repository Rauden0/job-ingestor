import asyncio
import logging
from datetime import datetime, timedelta

import pytest

from job_ingestor.application.budget import crawl_budget
from job_ingestor.application.crawling import (
    CrawlReport,
    CrawlSource,
    PlanCrawls,
    fetch_deadline,
)
from job_ingestor.domain.errors import (
    AdapterNotAvailable,
    CrawlError,
    CrawlSuperseded,
    FetchFailed,
    ParseFailed,
    PublishFailed,
    RateLimited,
    SourceNotFound,
    StorageFailed,
)
from job_ingestor.domain.events import CrawlRequested
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import Source, SourceDraft, SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.helpers import collect_each
from tests.unit.fakes import (
    NOW,
    FixedAdapters,
    FixedClock,
    InMemoryFingerprintStore,
    InMemorySourceRepository,
    RecordingPublisher,
    StubAdapter,
)


def posting(external_id: str, location: str = "Brno", text: str = "x") -> Posting:
    return Posting(external_id, f"https://x/{external_id}", "Dev", "Acme", location, text)


async def add_source(
    repository: InMemorySourceRepository, settings: SourceSettings | None = None
) -> Source:
    draft = SourceDraft(SourceKind.GREENHOUSE, "acme", settings or SourceSettings())
    return (await repository.add(draft, NOW)).unwrap()


class Setup:
    def __init__(self, listing: Listing | FetchFailed) -> None:
        self.repository = InMemorySourceRepository()
        self.fingerprints = InMemoryFingerprintStore()
        self.publisher = RecordingPublisher()
        self.clock = FixedClock()
        result = Err(listing) if isinstance(listing, FetchFailed) else Ok(listing)
        self.adapter = StubAdapter(result)
        self.use_case = CrawlSource(
            self.repository,
            self.fingerprints,
            FixedAdapters({SourceKind.GREENHOUSE: self.adapter}),
            self.publisher,
            self.clock,
        )


async def test_crawl_publishes_all_postings_on_first_run() -> None:
    setup = Setup(Listing((posting("1"), posting("2")), complete=True))
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Ok(CrawlReport(source.id, listed=2, published=2, complete=True))
    assert [p.external_id for p in setup.publisher.postings[0][1]] == ["1", "2"]
    assert setup.publisher.completed[0].external_ids == ("1", "2")
    assert setup.publisher.completed[0].complete


async def test_listing_is_scoped_to_the_source_slug_under_a_shared_key() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository, SourceSettings(source_key="jobs.cz"))

    await setup.use_case.execute(setup.repository.lease(source.id))

    completed = setup.publisher.completed[0]
    assert (completed.source_key, completed.scope) == ("jobs.cz", "acme")


async def test_listing_scope_equals_the_key_without_a_shared_key() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)

    await setup.use_case.execute(setup.repository.lease(source.id))

    completed = setup.publisher.completed[0]
    assert (completed.source_key, completed.scope) == ("acme", "acme")


async def test_crawl_publishes_only_changed_postings_on_next_run() -> None:
    setup = Setup(Listing((posting("1"), posting("2")), complete=True))
    source = await add_source(setup.repository)
    await setup.use_case.execute(setup.repository.lease(source.id))
    setup.adapter.result = Ok(Listing((posting("1"), posting("2", text="new")), complete=True))

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result and result.value.published == 1
    assert [p.external_id for p in setup.publisher.postings[-1][1]] == ["2"]


async def test_crawl_without_changes_still_reports_completed_listing() -> None:
    setup = Setup(Listing((posting("1"),), complete=False))
    source = await add_source(setup.repository)
    await setup.use_case.execute(setup.repository.lease(source.id))

    await setup.use_case.execute(setup.repository.lease(source.id))

    assert len(setup.publisher.postings) == 1
    assert len(setup.publisher.completed) == 2
    assert not setup.publisher.completed[-1].complete


async def test_complete_listing_forgets_fingerprints_of_postings_no_longer_listed() -> None:
    setup = Setup(Listing((posting("1"), posting("2")), complete=True))
    source = await add_source(setup.repository)
    await setup.use_case.execute(setup.repository.lease(source.id))
    setup.adapter.result = Ok(Listing((posting("2"),), complete=True))

    await setup.use_case.execute(setup.repository.lease(source.id))

    assert set(setup.fingerprints.by_source[source.id]) == {"2"}


async def test_empty_complete_listing_keeps_every_fingerprint() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    await setup.use_case.execute(setup.repository.lease(source.id))
    setup.adapter.result = Ok(Listing((), complete=True))

    await setup.use_case.execute(setup.repository.lease(source.id))

    assert set(setup.fingerprints.by_source[source.id]) == {"1"}


async def test_incomplete_listing_keeps_fingerprints_of_postings_it_lacks() -> None:
    setup = Setup(Listing((posting("1"), posting("2")), complete=True))
    source = await add_source(setup.repository)
    await setup.use_case.execute(setup.repository.lease(source.id))
    setup.adapter.result = Ok(Listing((posting("2"),), complete=False))

    await setup.use_case.execute(setup.repository.lease(source.id))

    assert set(setup.fingerprints.by_source[source.id]) == {"1", "2"}


async def test_reappearing_posting_is_published_again_after_a_complete_listing() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    await setup.use_case.execute(setup.repository.lease(source.id))
    setup.adapter.result = Ok(Listing((posting("2"),), complete=True))
    await setup.use_case.execute(setup.repository.lease(source.id))
    setup.adapter.result = Ok(Listing((posting("1"),), complete=True))

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result and result.value.published == 1


async def test_crawl_applies_location_filter() -> None:
    setup = Setup(Listing((posting("1", "Brno"), posting("2", "Berlin")), complete=True))
    source = await add_source(setup.repository, SourceSettings(location_filter="brno"))

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result and result.value.listed == 1
    assert setup.publisher.completed[0].external_ids == ("1",)


async def test_crawl_success_schedules_next_run_after_interval() -> None:
    setup = Setup(Listing((), complete=True))
    source = await add_source(setup.repository)

    await setup.use_case.execute(setup.repository.lease(source.id))

    schedule = setup.repository.sources[source.id].schedule
    assert schedule.next_crawl_at == NOW + source.crawl_interval
    assert schedule.last_success_at == NOW
    assert schedule.last_listed == 0


async def test_crawl_fetch_failure_backs_off_and_returns_error() -> None:
    error = FetchFailed("https://x", 503, "unavailable")
    setup = Setup(error)
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Err(error)
    schedule = setup.repository.sources[source.id].schedule
    assert schedule.consecutive_failures == 1
    assert schedule.next_crawl_at == NOW + timedelta(minutes=5)
    assert not setup.publisher.completed


async def test_rate_limited_crawl_is_not_retried_before_retry_after() -> None:
    setup = Setup(Listing((), complete=True))
    setup.adapter.result = Err(RateLimited("https://x", 7200.0))
    source = await add_source(setup.repository)

    await setup.use_case.execute(setup.repository.lease(source.id))

    schedule = setup.repository.sources[source.id].schedule
    assert schedule.next_crawl_at == NOW + timedelta(hours=2)


async def test_crawl_with_crashing_adapter_records_a_source_failure() -> None:
    class Crashing:
        async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
            raise RecursionError("maximum recursion depth exceeded")

    setup = Setup(Listing((), complete=True))
    setup.use_case = CrawlSource(
        setup.repository,
        setup.fingerprints,
        FixedAdapters({SourceKind.GREENHOUSE: Crashing()}),
        setup.publisher,
        setup.clock,
    )
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert isinstance(result, Err)
    assert isinstance(result.error, ParseFailed)
    assert "RecursionError" in result.error.reason
    schedule = setup.repository.sources[source.id].schedule
    assert schedule.consecutive_failures == 1
    assert schedule.last_error is not None and "RecursionError" in schedule.last_error


async def test_crawl_that_outlives_its_deadline_is_a_source_failure() -> None:
    class Hanging:
        async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
            await asyncio.sleep(10)
            return Ok(Listing((), complete=True))

    setup = Setup(Listing((), complete=True))
    use_case = CrawlSource(
        setup.repository,
        setup.fingerprints,
        FixedAdapters({SourceKind.GREENHOUSE: Hanging()}),
        setup.publisher,
        setup.clock,
        lease=timedelta(milliseconds=25),
    )
    source = await add_source(setup.repository)

    result = await use_case.execute(setup.repository.lease(source.id))

    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "did not finish" in result.error.reason
    assert setup.repository.sources[source.id].schedule.consecutive_failures == 1
    assert not setup.publisher.completed


async def test_request_whose_lease_was_replaced_is_skipped() -> None:
    """A request that waited out its lease in the queue (or in a retry queue) must not crawl
    next to the one the planner published for the newer lease."""
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    stale = setup.repository.lease(source.id, NOW - timedelta(minutes=15))
    current = setup.repository.lease(source.id)

    skipped = await setup.use_case.execute(stale)

    assert skipped == Err(CrawlSuperseded(source.id, stale.lease_token))
    assert setup.publisher.postings == []
    assert setup.publisher.completed == []
    assert setup.repository.sources[source.id].schedule.consecutive_failures == 0
    assert await setup.use_case.execute(current)


async def test_request_whose_crawl_already_finished_is_skipped() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    request = setup.repository.lease(source.id)
    assert await setup.use_case.execute(request)

    again = await setup.use_case.execute(request)

    assert again == Err(CrawlSuperseded(source.id, request.lease_token))
    assert len(setup.publisher.completed) == 1


async def test_retried_request_crawls_again_while_its_lease_is_out() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    request = setup.repository.lease(source.id)
    setup.publisher.fail_with = PublishFailed("broker down")
    assert await setup.use_case.execute(request) == Err(PublishFailed("broker down"))
    setup.publisher.fail_with = None

    assert await setup.use_case.execute(request)


async def test_crawl_start_renews_the_lease_for_a_full_lease() -> None:
    """The planner must not lease the source again while it is being crawled, however long
    the request waited in the queue."""
    setup = Setup(Listing((), complete=True))
    source = await add_source(setup.repository)
    request = setup.repository.lease(source.id, NOW - timedelta(minutes=14))
    leased_during_fetch: list[datetime | None] = []

    class Watching:
        async def fetch(self, fetched: Source) -> Result[Listing, CrawlError]:
            leased_during_fetch.append(setup.repository.sources[source.id].schedule.leased_until)
            return Ok(Listing((), complete=True))

    use_case = CrawlSource(
        setup.repository,
        setup.fingerprints,
        FixedAdapters({SourceKind.GREENHOUSE: Watching()}),
        setup.publisher,
        setup.clock,
        lease=timedelta(minutes=15),
    )
    assert await use_case.execute(request)

    assert leased_during_fetch == [NOW + timedelta(minutes=15)]
    assert setup.repository.sources[source.id].schedule.leased_until is None


async def test_crawl_request_logs_how_long_it_waited(caplog: pytest.LogCaptureFixture) -> None:
    setup = Setup(Listing((), complete=True))
    source = await add_source(setup.repository)
    request = setup.repository.lease(source.id, NOW - timedelta(minutes=3))

    with caplog.at_level(logging.INFO):
        await setup.use_case.execute(request)

    assert "requested 180s ago" in caplog.text


class OneByOne:
    """Fetches one posting after another, the way detail-page adapters do."""

    def __init__(self, count: int, seconds_each: float) -> None:
        self.ids = [str(n) for n in range(count)]
        self.seconds_each = seconds_each

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        async def one(external_id: str) -> Result[Posting, FetchFailed]:
            await asyncio.sleep(self.seconds_each)
            return Ok(posting(external_id))

        collected = await collect_each(self.ids, one)
        return collected.map(lambda c: Listing(c.items, complete=c.complete))


async def test_crawl_cut_off_by_the_fetch_deadline_publishes_what_it_has() -> None:
    setup = Setup(Listing((), complete=True))
    use_case = CrawlSource(
        setup.repository,
        setup.fingerprints,
        FixedAdapters({SourceKind.GREENHOUSE: OneByOne(count=50, seconds_each=0.02)}),
        setup.publisher,
        setup.clock,
        lease=timedelta(milliseconds=250),
    )
    source = await add_source(setup.repository)

    result = await use_case.execute(setup.repository.lease(source.id))

    assert result and not result.value.complete
    assert 0 < result.value.published < 50
    published = [p.external_id for p in setup.publisher.postings[0][1]]
    assert setup.publisher.completed[0].external_ids == tuple(published)
    assert not setup.publisher.completed[0].complete
    assert set(setup.fingerprints.by_source[source.id]) == set(published)
    assert setup.repository.sources[source.id].schedule.consecutive_failures == 0


async def test_adapter_learns_which_postings_the_crawl_already_has() -> None:
    setup = Setup(Listing((posting("1"), posting("2")), complete=True))
    source = await add_source(setup.repository)
    await setup.use_case.execute(setup.repository.lease(source.id))
    seen: list[frozenset[str]] = []

    class Watching:
        async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
            seen.append(crawl_budget().known)
            return Ok(Listing((), complete=False))

    setup.adapter.fetch = Watching().fetch  # type: ignore[method-assign]
    await setup.use_case.execute(setup.repository.lease(source.id))

    assert seen == [frozenset({"1", "2"})]
    assert crawl_budget().known == frozenset()


async def test_postings_listed_as_unchanged_count_as_listed_without_a_publish() -> None:
    setup = Setup(Listing((posting("1"), posting("2")), complete=True))
    source = await add_source(setup.repository)
    await setup.use_case.execute(setup.repository.lease(source.id))
    setup.adapter.result = Ok(
        Listing((posting("3"),), complete=True, unchanged=("1", "never-published"))
    )

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Ok(CrawlReport(source.id, listed=2, published=1, complete=True))
    assert setup.publisher.postings[-1][1] == (posting("3"),)
    assert setup.publisher.completed[-1].external_ids == ("3", "1")
    assert set(setup.fingerprints.by_source[source.id]) == {"1", "3"}


def test_fetch_deadline_ends_inside_the_lease() -> None:
    assert fetch_deadline(NOW + timedelta(minutes=15), timedelta(minutes=15)) == NOW + timedelta(
        minutes=12
    )


async def test_fingerprints_are_stored_before_the_postings_are_published() -> None:
    """The repeater forgets the fingerprint of a posting it dead-letters; a fingerprint
    written after the publish could land after that and hide the posting for good."""
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    stored_at_publish: list[set[str]] = []
    publish = setup.publisher.publish_postings

    async def publish_postings(
        source: Source, postings: tuple[Posting, ...], crawled_at: datetime
    ) -> Result[None, PublishFailed]:
        stored_at_publish.append(set(setup.fingerprints.by_source.get(source.id, {})))
        return await publish(source, postings, crawled_at)

    setup.publisher.publish_postings = publish_postings  # type: ignore[method-assign]

    await setup.use_case.execute(setup.repository.lease(source.id))

    assert stored_at_publish == [{"1"}]


async def test_crawl_that_cannot_remember_publishes_nothing() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    setup.fingerprints.fail_remember_with = StorageFailed("db down")
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Err(StorageFailed("db down"))
    assert setup.publisher.postings == []
    assert setup.publisher.completed == []


async def test_changed_posting_whose_publish_failed_is_published_by_the_next_crawl() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    await setup.use_case.execute(setup.repository.lease(source.id))
    setup.adapter.result = Ok(Listing((posting("1", text="new"),), complete=True))
    setup.publisher.fail_with = PublishFailed("broker down")
    await setup.use_case.execute(setup.repository.lease(source.id))

    setup.publisher.fail_with = None
    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result and result.value.published == 1
    assert setup.publisher.postings[-1][1] == (posting("1", text="new"),)


async def test_unpublished_postings_that_stay_remembered_are_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    setup.publisher.fail_with = PublishFailed("broker down")
    setup.fingerprints.fail_forget_with = StorageFailed("db down")
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Err(PublishFailed("broker down"))
    assert "1 postings were not published but stay remembered" in caplog.text


async def test_crawl_publish_failure_does_not_remember_fingerprints() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    setup.publisher.fail_with = PublishFailed("broker down")
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Err(PublishFailed("broker down"))
    assert setup.fingerprints.by_source.get(source.id, {}) == {}
    assert setup.repository.sources[source.id].schedule.consecutive_failures == 0


async def test_crawl_without_adapter_returns_typed_error() -> None:
    setup = Setup(Listing((), complete=True))
    source = (await setup.repository.add(SourceDraft(SourceKind.LEVER, "x"), NOW)).unwrap()

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Err(AdapterNotAvailable(SourceKind.LEVER))


async def test_crawl_of_unknown_source_returns_not_found() -> None:
    setup = Setup(Listing((), complete=True))
    assert await setup.use_case.execute(CrawlRequested(99)) == Err(SourceNotFound(99))


async def test_crawl_fingerprint_failure_publishes_nothing() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    setup.fingerprints.fail_with = StorageFailed("db down")
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Err(StorageFailed("db down"))
    assert setup.publisher.postings == []
    schedule = setup.repository.sources[source.id].schedule
    assert (schedule.consecutive_failures, schedule.last_error) == (0, None)


async def test_crawl_success_with_unsaved_schedule_returns_storage_error() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    setup.repository.fail_saves_with = StorageFailed("db down")

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Err(StorageFailed("db down"))


async def test_crawl_failure_with_unsaved_schedule_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    error = FetchFailed("https://x", 503, "unavailable")
    setup = Setup(error)
    source = await add_source(setup.repository)
    setup.repository.fail_saves_with = StorageFailed("db down")

    with caplog.at_level(logging.ERROR):
        result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result == Err(error)
    assert "crawl failure not recorded" in caplog.text


async def test_plan_crawls_requests_due_sources_and_leases_them() -> None:
    repository = InMemorySourceRepository()
    publisher = RecordingPublisher()
    first = await add_source(repository)
    await repository.add(SourceDraft(SourceKind.LEVER, "later"), NOW + timedelta(hours=1))
    plan = PlanCrawls(repository, publisher, FixedClock(), lease=timedelta(minutes=10))

    result = await plan.execute(limit=10)

    assert result and result.value.requested == 1
    assert publisher.requested == [CrawlRequested(first.id, lease_token=1, requested_at=NOW)]
    assert repository.sources[first.id].schedule.next_crawl_at == NOW + timedelta(minutes=10)


async def test_plan_crawls_reports_publish_failures() -> None:
    repository = InMemorySourceRepository()
    publisher = RecordingPublisher(fail_with=PublishFailed("down"))
    await add_source(repository)

    result = await PlanCrawls(repository, publisher, FixedClock()).execute(limit=10)

    assert result and result.value.requested == 0
    assert result.value.failed == (PublishFailed("down"),)


async def test_crawl_stamps_both_messages_with_the_fetch_start_time() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    started = setup.clock.current

    class SlowAdapter:
        async def fetch(self, fetched: Source) -> Result[Listing, CrawlError]:
            setup.clock.current = started + timedelta(minutes=10)
            return Ok(Listing((posting("1"),), complete=True))

    use_case = CrawlSource(
        setup.repository,
        setup.fingerprints,
        FixedAdapters({SourceKind.GREENHOUSE: SlowAdapter()}),
        setup.publisher,
        setup.clock,
    )
    assert await use_case.execute(setup.repository.lease(source.id))

    assert setup.publisher.crawled_at == [started]
    assert [event.crawled_at for event in setup.publisher.completed] == [started]


async def test_crawl_publishes_a_posting_with_a_lone_surrogate_with_it_replaced() -> None:
    """A lone surrogate (from JSON) made fingerprint() raise outside the Result path, so the
    crawl crashed unrecorded on every attempt."""
    broken = Posting("1", "https://x/1", "Dev \ud800", "Acme", "Brno", "<p>\udc00</p>")
    setup = Setup(Listing((broken,), complete=True))
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result and result.value.published == 1
    [published] = setup.publisher.postings[0][1]
    assert (published.title, published.description_html) == ("Dev \ufffd", "<p>\ufffd</p>")


async def test_crawl_drops_postings_whose_id_the_fingerprint_store_cannot_hold() -> None:
    """Postgres refuses NUL and index rows over about 2.7 KB; failing in remember() after an
    earlier publish would republish the whole source on every crawl."""
    nul_id = posting(f"1{chr(0)}")
    long_id = posting("x" * 5000)
    setup = Setup(Listing((nul_id, long_id, posting("3")), complete=True))
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result and result.value.listed == 1
    assert [p.external_id for p in setup.publisher.postings[0][1]] == ["3"]
    assert setup.publisher.completed[0].external_ids == ("3",)
    assert set(setup.fingerprints.by_source[source.id]) == {"3"}


async def test_crawl_drops_postings_without_a_web_url() -> None:
    bad = Posting("2", "javascript:alert(1)", "Dev", "Acme", "Brno", "x")
    setup = Setup(Listing((posting("1"), bad), complete=True))
    source = await add_source(setup.repository)

    result = await setup.use_case.execute(setup.repository.lease(source.id))

    assert result and result.value.listed == 1
    assert [p.external_id for p in setup.publisher.postings[0][1]] == ["1"]
    assert setup.publisher.completed[0].external_ids == ("1",)


class CancelledPublisher(RecordingPublisher):
    async def publish_postings(
        self, source: Source, postings: tuple[Posting, ...], crawled_at: datetime
    ) -> Result[None, PublishFailed]:
        raise asyncio.CancelledError


async def test_crawl_cancelled_while_publishing_does_not_remember_fingerprints() -> None:
    setup = Setup(Listing((posting("1"),), complete=True))
    source = await add_source(setup.repository)
    use_case = CrawlSource(
        setup.repository,
        setup.fingerprints,
        FixedAdapters({SourceKind.GREENHOUSE: setup.adapter}),
        CancelledPublisher(),
        setup.clock,
    )

    with pytest.raises(asyncio.CancelledError):
        await use_case.execute(setup.repository.lease(source.id))

    assert setup.fingerprints.by_source.get(source.id, {}) == {}
