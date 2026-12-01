from datetime import datetime, timedelta
from typing import Protocol

from job_ingestor.domain.adapter_settings import SettingValues
from job_ingestor.domain.errors import (
    AdapterNotAvailable,
    CrawlError,
    CrawlInProgress,
    CrawlSuperseded,
    DeliveryError,
    FetchError,
    InvalidAdapterSetting,
    ProbeError,
    PublishFailed,
    SourceAlreadyRegistered,
    SourceNotFound,
    StorageFailed,
)
from job_ingestor.domain.events import CrawlCompleted, CrawlRequested
from job_ingestor.domain.posting import Listing, Posting, PostingRef
from job_ingestor.domain.result import Result
from job_ingestor.domain.source import CrawlSchedule, Source, SourceDraft, SourceKind


class Clock(Protocol):
    def now(self) -> datetime: ...


class SourceRepository(Protocol):
    async def add(
        self, draft: SourceDraft, next_crawl_at: datetime
    ) -> Result[Source, SourceAlreadyRegistered | StorageFailed]: ...

    async def get(self, source_id: int) -> Result[Source, SourceNotFound | StorageFailed]: ...

    async def list_all(self) -> Result[tuple[Source, ...], StorageFailed]: ...

    async def lease_due(
        self, now: datetime, lease: timedelta, limit: int
    ) -> Result[tuple[Source, ...], StorageFailed]: ...

    async def save_schedule(
        self, source_id: int, schedule: CrawlSchedule
    ) -> Result[None, StorageFailed]: ...

    async def set_enabled(
        self, source_id: int, enabled: bool
    ) -> Result[Source, SourceNotFound | StorageFailed]: ...

    async def request_crawl(
        self, source_id: int, now: datetime
    ) -> Result[Source, SourceNotFound | CrawlInProgress | StorageFailed]:
        """Makes the source due at `now` unless a crawl of it is leased out."""
        ...

    async def renew_lease(
        self, source_id: int, lease_token: int, now: datetime, lease: timedelta
    ) -> Result[Source, SourceNotFound | CrawlSuperseded | StorageFailed]:
        """Extends the lease to `now + lease`, atomically, if it is still the one with
        `lease_token`."""
        ...


class FingerprintStore(Protocol):
    async def known(self, source_id: int) -> Result[dict[str, str], StorageFailed]: ...

    async def remember(
        self, source_id: int, postings: tuple[Posting, ...]
    ) -> Result[None, StorageFailed]: ...

    async def forget_missing(
        self, source_id: int, listed: tuple[str, ...]
    ) -> Result[None, StorageFailed]:
        """After a complete listing: drops the postings of the source it no longer has."""
        ...

    async def forget(
        self, source_id: int, external_ids: tuple[str, ...]
    ) -> Result[None, StorageFailed]:
        """Drops these postings of the source, so its next crawl publishes them again."""
        ...

    async def forget_undelivered(self, posting: PostingRef) -> Result[None, StorageFailed]:
        """Drops the posting from every source of its kind that publishes under its key:
        JobMatcher never accepted it, so whichever of them lists it next sends it again."""
        ...


class SourceAdapter(Protocol):
    async def fetch(self, source: Source) -> Result[Listing, CrawlError]: ...


type AdapterError = AdapterNotAvailable | InvalidAdapterSetting | StorageFailed


class Adapters(Protocol):
    async def get(self, kind: SourceKind) -> Result[SourceAdapter, AdapterError]: ...


class AdapterFactory(Protocol):
    def build(self, kind: SourceKind, settings: SettingValues) -> SourceAdapter | None: ...


class AdapterSettingsRepository(Protocol):
    async def load_all(self) -> Result[dict[str, dict[str, object]], StorageFailed]: ...

    async def load(self, kind: str) -> Result[dict[str, object], StorageFailed]: ...

    async def save(self, kind: str, updates: SettingValues) -> Result[None, StorageFailed]: ...


class PageFetcher(Protocol):
    async def fetch_text(self, url: str) -> Result[str, FetchError]: ...


class EventPublisher(Protocol):
    async def publish_postings(
        self, source: Source, postings: tuple[Posting, ...], crawled_at: datetime
    ) -> Result[None, PublishFailed]: ...

    async def publish_crawl_completed(
        self, event: CrawlCompleted
    ) -> Result[None, PublishFailed]: ...

    async def publish_crawl_requested(
        self, event: CrawlRequested
    ) -> Result[None, PublishFailed]: ...


class JobMatcher(Protocol):
    async def send(self, path: str, body: bytes) -> Result[None, DeliveryError]: ...

    async def ready(self) -> Result[None, ProbeError]:
        """Ok only while JobMatcher would accept an event: its database and embedder are up
        and it accepts our ingest token."""
        ...


class Timer(Protocol):
    def monotonic(self) -> float: ...

    async def sleep(self, seconds: float) -> None: ...


class Readiness(Protocol):
    async def check(self) -> Result[None, StorageFailed]: ...
