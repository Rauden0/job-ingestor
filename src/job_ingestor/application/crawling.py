import asyncio
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta

from job_ingestor.application.budget import CrawlBudget, spending
from job_ingestor.application.ports import (
    Adapters,
    Clock,
    EventPublisher,
    FingerprintStore,
    SourceRepository,
)
from job_ingestor.domain.errors import (
    CrawlError,
    CrawlSuperseded,
    FetchFailed,
    IngestError,
    ParseFailed,
    PublishFailed,
    RateLimited,
    SourceDisabled,
    SourceNotFound,
    StorageFailed,
)
from job_ingestor.domain.events import CrawlCompleted, CrawlRequested
from job_ingestor.domain.posting import (
    MAX_EXTERNAL_ID_BYTES,
    Listing,
    Posting,
    changed_postings,
    deduplicate,
    drop_non_web_urls,
    filter_by_location,
    sanitized,
    storable_id,
)
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import (
    Source,
    schedule_after_failure,
    schedule_after_success,
)
from job_ingestor.log import get_logger

DEFAULT_LEASE = timedelta(minutes=15)


def fetch_deadline(leased_until: datetime, lease: timedelta) -> datetime:
    """Fetching must end well inside the lease, leaving the rest to publish; past the lease
    the planner requests the same source again."""
    return leased_until - lease / 5


log = get_logger(__name__)


def listed_ids(
    postings: tuple[Posting, ...], unchanged: tuple[str, ...], known: Mapping[str, str]
) -> tuple[str, ...]:
    """Ids of the fetched postings, then those the adapter left unfetched as unchanged; an
    unchanged id the crawl has no fingerprint for was never published, so it is left out."""
    fetched = tuple(p.external_id for p in postings)
    return tuple(dict.fromkeys((*fetched, *(i for i in unchanged if i in known))))


type CrawlSourceError = (
    CrawlError | SourceNotFound | SourceDisabled | CrawlSuperseded | StorageFailed | PublishFailed
)


@dataclass(frozen=True, slots=True)
class PlanReport:
    requested: int
    failed: tuple[PublishFailed, ...]


class PlanCrawls:
    def __init__(
        self,
        repository: SourceRepository,
        publisher: EventPublisher,
        clock: Clock,
        lease: timedelta = DEFAULT_LEASE,
    ) -> None:
        self._repository = repository
        self._publisher = publisher
        self._clock = clock
        self._lease = lease

    async def execute(self, limit: int) -> Result[PlanReport, StorageFailed]:
        now = self._clock.now()
        due = await self._repository.lease_due(now, self._lease, limit)
        if not due:
            return due
        log.debug("leased %d due sources: %s", len(due.value), [s.id for s in due.value])
        results = [
            await self._publisher.publish_crawl_requested(
                CrawlRequested(source.id, source.schedule.lease_token, now)
            )
            for source in due.value
        ]
        failed = tuple(r.error for r in results if isinstance(r, Err))
        return Ok(PlanReport(requested=len(results) - len(failed), failed=failed))


@dataclass(frozen=True, slots=True)
class CrawlReport:
    source_id: int
    listed: int
    published: int
    complete: bool


class CrawlSource:
    def __init__(
        self,
        repository: SourceRepository,
        fingerprints: FingerprintStore,
        adapters: Adapters,
        publisher: EventPublisher,
        clock: Clock,
        lease: timedelta = DEFAULT_LEASE,
    ) -> None:
        self._repository = repository
        self._fingerprints = fingerprints
        self._adapters = adapters
        self._publisher = publisher
        self._clock = clock
        self._lease = lease

    async def execute(self, request: CrawlRequested) -> Result[CrawlReport, CrawlSourceError]:
        source = await self._start(request)
        if not source:
            return source
        crawled = await self._crawl(source.value)
        if not crawled:
            if not isinstance(crawled.error, StorageFailed | PublishFailed):
                await self._record_failure(source.value, crawled.error)
            return crawled
        return await self._record_success(source.value, crawled.value)

    async def _start(
        self, request: CrawlRequested
    ) -> Result[Source, SourceNotFound | SourceDisabled | CrawlSuperseded | StorageFailed]:
        # A request queued, retrying or replayed from before its source was disabled.
        current = await self._repository.get(request.source_id)
        if not current:
            return current
        if not current.value.enabled:
            return Err(SourceDisabled(request.source_id))
        now = self._clock.now()
        source = await self._repository.renew_lease(
            request.source_id, request.lease_token, now, self._lease
        )
        if not source:
            return source
        requested_at = request.requested_at or now
        log.info(
            "crawling source %d (%s/%s), requested %.0fs ago",
            source.value.id,
            source.value.kind,
            source.value.slug,
            (now - requested_at).total_seconds(),
        )
        return source

    async def _crawl(
        self, source: Source
    ) -> Result[CrawlReport, CrawlError | StorageFailed | PublishFailed]:
        fetched_at = self._clock.now()
        known = await self._fingerprints.known(source.id)
        if not known:
            return known
        listing = await self._fetch(source, frozenset(known.value))
        if not listing:
            return listing
        postings = self._accepted(source, listing.value.postings)
        listed = listed_ids(postings, listing.value.unchanged, known.value)
        to_publish = changed_postings(postings, known.value)
        log.debug("source %d: %d new or changed postings", source.id, len(to_publish))
        published = await self._publish(source, to_publish, fetched_at)
        if not published:
            return published
        complete = listing.value.complete
        completed = await self._publish_completed(source, listed, complete, fetched_at)
        if not completed:
            return completed
        forgotten = await self._forget_missing(source, listed, complete)
        if not forgotten:
            return forgotten
        return Ok(CrawlReport(source.id, len(listed), len(to_publish), complete))

    def _accepted(self, source: Source, fetched: tuple[Posting, ...]) -> tuple[Posting, ...]:
        clean = tuple(p for p in map(sanitized, fetched) if storable_id(p))
        if len(clean) < len(fetched):
            log.warning(
                "source %d: dropped %d postings whose external_id holds a NUL or is longer "
                "than %d bytes",
                source.id,
                len(fetched) - len(clean),
                MAX_EXTERNAL_ID_BYTES,
            )
        linked = drop_non_web_urls(clean)
        if len(linked) < len(clean):
            log.warning(
                "source %d: dropped %d postings without an http(s) url",
                source.id,
                len(clean) - len(linked),
            )
        postings = deduplicate(filter_by_location(linked, source.settings.location_filter))
        log.debug(
            "source %d: fetched %d postings, %d after url and location filter and dedup",
            source.id,
            len(fetched),
            len(postings),
        )
        return postings

    async def _fetch(
        self, source: Source, known: frozenset[str]
    ) -> Result[Listing, CrawlError | StorageFailed]:
        """Adapters that fetch page by page or item by item stop at the fetch deadline and
        return what they have; any other adapter is cut off a little later and fails."""
        adapter = await self._adapters.get(source.kind)
        if not adapter:
            return adapter
        seconds = self._seconds_to_deadline(source)
        budget = CrawlBudget(asyncio.get_running_loop().time() + seconds, known)
        cutoff = seconds + (self._lease / 10).total_seconds()
        try:
            with spending(budget):
                async with asyncio.timeout(cutoff):
                    return await adapter.value.fetch(source)
        except TimeoutError:
            return Err(FetchFailed(source.key, None, f"crawl did not finish within {cutoff:.0f}s"))
        except Exception as exc:  # a bug or odd input in one adapter is a failure of that source
            log.exception("source %d: adapter %s crashed", source.id, source.kind)
            return Err(ParseFailed(source.key, f"adapter crashed: {type(exc).__name__}: {exc}"))

    def _seconds_to_deadline(self, source: Source) -> float:
        leased_until = source.schedule.leased_until or self._clock.now() + self._lease
        deadline = fetch_deadline(leased_until, self._lease)
        return max(0.0, (deadline - self._clock.now()).total_seconds())

    async def _publish(
        self, source: Source, postings: tuple[Posting, ...], fetched_at: datetime
    ) -> Result[None, PublishFailed | StorageFailed]:
        if not postings:
            return Ok(None)
        # Remembered before publishing: the repeater forgets the fingerprint of a posting it
        # dead-letters, which can happen within milliseconds of the publish.
        remembered = await self._fingerprints.remember(source.id, postings)
        if not remembered:
            return remembered
        try:
            published = await self._publisher.publish_postings(source, postings, fetched_at)
        except BaseException:  # cancelled by a shutdown, or a bug: the postings are not out
            await self._forget_unpublished(source, postings)
            raise
        if not published:
            await self._forget_unpublished(source, postings)
        return published

    async def _forget_unpublished(self, source: Source, postings: tuple[Posting, ...]) -> None:
        forgotten = await self._fingerprints.forget(
            source.id, tuple(p.external_id for p in postings)
        )
        if not forgotten:
            log.error(
                "source %d: %d postings were not published but stay remembered, so no crawl "
                "sends them until they change: %s",
                source.id,
                len(postings),
                forgotten.error.reason,
            )

    async def _publish_completed(
        self, source: Source, listed: tuple[str, ...], complete: bool, fetched_at: datetime
    ) -> Result[None, PublishFailed]:
        event = CrawlCompleted(
            source_kind=source.kind,
            source_key=source.key,
            scope=source.slug,
            external_ids=listed,
            complete=complete,
            crawled_at=fetched_at,
        )
        return await self._publisher.publish_crawl_completed(event)

    async def _forget_missing(
        self, source: Source, listed: tuple[str, ...], complete: bool
    ) -> Result[None, StorageFailed]:
        # An empty listing is more often a broken source than a board with no jobs left, and
        # JobMatcher closes nothing on one: the fingerprints stay.
        if not complete or not listed:
            return Ok(None)
        return await self._fingerprints.forget_missing(source.id, listed)

    async def _record_success(
        self, source: Source, report: CrawlReport
    ) -> Result[CrawlReport, StorageFailed]:
        schedule = schedule_after_success(
            source.schedule, self._clock.now(), source.crawl_interval, report.listed
        )
        saved = await self._repository.save_schedule(source.id, schedule)
        if saved:
            log.info("source %d: next crawl at %s", source.id, schedule.next_crawl_at.isoformat())
        return saved.map(lambda _: report)

    async def _record_failure(self, source: Source, error: IngestError) -> None:
        limited = error if isinstance(error, RateLimited) else None
        schedule = schedule_after_failure(
            source.schedule,
            self._clock.now(),
            source.crawl_interval,
            error.message,
            retry_after_s=limited.retry_after_s if limited else None,
            foreign_host=limited.foreign_host if limited else False,
        )
        saved = await self._repository.save_schedule(source.id, schedule)
        if not saved:
            log.error("source %d: crawl failure not recorded: %s", source.id, saved.error.message)
            return
        log.warning(
            "source %d: failure #%d, retry at %s",
            source.id,
            schedule.consecutive_failures,
            schedule.next_crawl_at.isoformat(),
        )
