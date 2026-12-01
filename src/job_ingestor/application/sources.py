from dataclasses import dataclass

from job_ingestor.application.ports import Clock, PageFetcher, SourceRepository
from job_ingestor.domain.detection import detect_sources
from job_ingestor.domain.errors import (
    CrawlInProgress,
    FetchFailed,
    InvalidSourceConfig,
    RateLimited,
    SourceAlreadyRegistered,
    SourceNotDetected,
    SourceNotFound,
    StorageFailed,
)
from job_ingestor.domain.health import SourceHealth, health_summary, source_health
from job_ingestor.domain.result import Err, Ok, Result, partition
from job_ingestor.domain.source import Source, SourceDraft, validate_draft
from job_ingestor.log import get_logger

type RegisterError = InvalidSourceConfig | SourceAlreadyRegistered | StorageFailed
type DiscoverError = FetchFailed | RateLimited | SourceNotDetected
type ScheduleCrawlError = SourceNotFound | CrawlInProgress | StorageFailed

log = get_logger(__name__)


class RegisterSource:
    def __init__(self, repository: SourceRepository, clock: Clock) -> None:
        self._repository = repository
        self._clock = clock

    async def execute(self, draft: SourceDraft) -> Result[Source, RegisterError]:
        valid = validate_draft(draft)
        if not valid:
            return valid
        added = await self._repository.add(valid.value, self._clock.now())
        if added:
            log.info("registered source %d (%s/%s)", added.value.id, draft.kind, draft.slug)
        return added


@dataclass(frozen=True, slots=True)
class DiscoveryReport:
    registered: tuple[Source, ...]
    skipped: tuple[RegisterError, ...]


class DiscoverSources:
    def __init__(self, fetcher: PageFetcher, register: RegisterSource) -> None:
        self._fetcher = fetcher
        self._register = register

    async def execute(self, url: str) -> Result[DiscoveryReport, DiscoverError]:
        page = await self._fetcher.fetch_text(url)
        if not page:
            return page
        drafts = detect_sources(f"{url}\n{page.value}")
        log.info("detected %d candidate sources at %s", len(drafts), url)
        if not drafts:
            return Err(SourceNotDetected(url))
        results = [await self._register.execute(draft) for draft in drafts]
        registered, skipped = partition(results)
        return Ok(DiscoveryReport(registered, skipped))


class SetSourceEnabled:
    def __init__(self, repository: SourceRepository) -> None:
        self._repository = repository

    async def execute(
        self, source_id: int, enabled: bool
    ) -> Result[Source, SourceNotFound | StorageFailed]:
        updated = await self._repository.set_enabled(source_id, enabled)
        if updated:
            log.info("source %d %s", source_id, "enabled" if enabled else "disabled")
        return updated


class ScheduleCrawlNow:
    def __init__(self, repository: SourceRepository, clock: Clock) -> None:
        self._repository = repository
        self._clock = clock

    async def execute(self, source_id: int) -> Result[Source, ScheduleCrawlError]:
        requested = await self._repository.request_crawl(source_id, self._clock.now())
        if requested:
            log.info("source %d scheduled for immediate crawl", source_id)
        return requested


class ListSources:
    def __init__(self, repository: SourceRepository, clock: Clock) -> None:
        self._repository = repository
        self._clock = clock

    async def execute(
        self, health: SourceHealth | None = None
    ) -> Result[tuple[Source, ...], StorageFailed]:
        sources = await self._repository.list_all()
        if not sources or health is None:
            return sources
        now = self._clock.now()
        return Ok(tuple(s for s in sources.value if source_health(s, now) is health))


class SummarizeHealth:
    def __init__(self, repository: SourceRepository, clock: Clock) -> None:
        self._repository = repository
        self._clock = clock

    async def execute(self) -> Result[dict[SourceHealth, int], StorageFailed]:
        sources = await self._repository.list_all()
        if not sources:
            return sources
        return Ok(health_summary(sources.value, self._clock.now()))


class GetSource:
    def __init__(self, repository: SourceRepository) -> None:
        self._repository = repository

    async def execute(self, source_id: int) -> Result[Source, SourceNotFound | StorageFailed]:
        return await self._repository.get(source_id)
