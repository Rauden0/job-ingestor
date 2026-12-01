import asyncio
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta

import aio_pika
import httpx
from aio_pika.exceptions import AMQPConnectionError

from job_ingestor.application.ports import AdapterError, SourceAdapter
from job_ingestor.domain.adapter_settings import SettingValues
from job_ingestor.domain.errors import (
    AdapterNotAvailable,
    CrawlError,
    CrawlInProgress,
    CrawlSuperseded,
    DeliveryError,
    FetchError,
    ProbeError,
    PublishFailed,
    SourceAlreadyRegistered,
    SourceNotFound,
    StorageFailed,
)
from job_ingestor.domain.events import CrawlCompleted, CrawlRequested
from job_ingestor.domain.posting import Listing, Posting, PostingRef, fingerprint
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import (
    CrawlSchedule,
    Source,
    SourceDraft,
    SourceKind,
    renew_lease,
    schedule_lease,
)

NOW = datetime(2026, 11, 25, 12, tzinfo=UTC)


@dataclass
class FixedClock:
    current: datetime = NOW

    def now(self) -> datetime:
        return self.current


@dataclass
class InMemorySourceRepository:
    sources: dict[int, Source] = field(default_factory=dict)
    fail_with: StorageFailed | None = None
    fail_saves_with: StorageFailed | None = None

    async def add(
        self, draft: SourceDraft, next_crawl_at: datetime
    ) -> Result[Source, SourceAlreadyRegistered | StorageFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        if any((s.kind, s.slug) == (draft.kind, draft.slug) for s in self.sources.values()):
            return Err(SourceAlreadyRegistered(draft.kind, draft.slug))
        source = Source(
            id=len(self.sources) + 1,
            kind=draft.kind,
            slug=draft.slug,
            settings=draft.settings,
            crawl_interval=draft.crawl_interval,
            enabled=True,
            schedule=CrawlSchedule(next_crawl_at),
        )
        self.sources[source.id] = source
        return Ok(source)

    async def get(self, source_id: int) -> Result[Source, SourceNotFound | StorageFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        source = self.sources.get(source_id)
        return Ok(source) if source else Err(SourceNotFound(source_id))

    async def list_all(self) -> Result[tuple[Source, ...], StorageFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        return Ok(tuple(self.sources.values()))

    async def lease_due(
        self, now: datetime, lease: timedelta, limit: int
    ) -> Result[tuple[Source, ...], StorageFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        due = [s for s in self.sources.values() if s.enabled and s.schedule.next_crawl_at <= now]
        for source in due[:limit]:
            new_schedule = schedule_lease(source.schedule, now, lease)
            self.sources[source.id] = replace(source, schedule=new_schedule)
        return Ok(tuple(self.sources[source.id] for source in due[:limit]))

    async def request_crawl(
        self, source_id: int, now: datetime
    ) -> Result[Source, SourceNotFound | CrawlInProgress | StorageFailed]:
        found = await self.get(source_id)
        if not found:
            return found
        schedule = found.value.schedule
        if schedule.leased_at(now):
            return Err(CrawlInProgress(source_id, schedule.leased_until or now))
        source = replace(found.value, schedule=replace(schedule, next_crawl_at=now))
        self.sources[source_id] = source
        return Ok(source)

    async def renew_lease(
        self, source_id: int, lease_token: int, now: datetime, lease: timedelta
    ) -> Result[Source, SourceNotFound | CrawlSuperseded | StorageFailed]:
        found = await self.get(source_id)
        if not found:
            return found
        renewed = renew_lease(found.value.schedule, lease_token, now, lease)
        if renewed is None:
            return Err(CrawlSuperseded(source_id, lease_token))
        self.sources[source_id] = replace(found.value, schedule=renewed)
        return Ok(self.sources[source_id])

    def lease(self, source_id: int, now: datetime = NOW) -> CrawlRequested:
        """What the planner does for one source, due or not."""
        source = self.sources[source_id]
        schedule = schedule_lease(source.schedule, now, timedelta(minutes=15))
        self.sources[source_id] = replace(source, schedule=schedule)
        return CrawlRequested(source_id, schedule.lease_token, now)

    async def save_schedule(
        self, source_id: int, schedule: CrawlSchedule
    ) -> Result[None, StorageFailed]:
        if self.fail_saves_with:
            return Err(self.fail_saves_with)
        self.sources[source_id] = replace(self.sources[source_id], schedule=schedule)
        return Ok(None)

    async def set_enabled(
        self, source_id: int, enabled: bool
    ) -> Result[Source, SourceNotFound | StorageFailed]:
        source = self.sources.get(source_id)
        if source is None:
            return Err(SourceNotFound(source_id))
        self.sources[source_id] = replace(source, enabled=enabled)
        return Ok(self.sources[source_id])


@dataclass
class InMemoryFingerprintStore:
    by_source: dict[int, dict[str, str]] = field(default_factory=dict)
    fail_with: StorageFailed | None = None
    fail_remember_with: StorageFailed | None = None
    fail_forget_with: StorageFailed | None = None
    # forget_undelivered: which source ids publish under (kind, key)
    sources_by_key: dict[tuple[SourceKind, str], tuple[int, ...]] = field(default_factory=dict)
    undelivered: list[PostingRef] = field(default_factory=list)

    async def known(self, source_id: int) -> Result[dict[str, str], StorageFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        return Ok(dict(self.by_source.get(source_id, {})))

    async def remember(
        self, source_id: int, postings: tuple[Posting, ...]
    ) -> Result[None, StorageFailed]:
        if self.fail_remember_with:
            return Err(self.fail_remember_with)
        stored = self.by_source.setdefault(source_id, {})
        stored.update({p.external_id: fingerprint(p) for p in postings})
        return Ok(None)

    async def forget_missing(
        self, source_id: int, listed: tuple[str, ...]
    ) -> Result[None, StorageFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        stored = self.by_source.get(source_id, {})
        self.by_source[source_id] = {k: v for k, v in stored.items() if k in set(listed)}
        return Ok(None)

    async def forget(
        self, source_id: int, external_ids: tuple[str, ...]
    ) -> Result[None, StorageFailed]:
        if self.fail_forget_with:
            return Err(self.fail_forget_with)
        for external_id in external_ids:
            self.by_source.get(source_id, {}).pop(external_id, None)
        return Ok(None)

    async def forget_undelivered(self, posting: PostingRef) -> Result[None, StorageFailed]:
        if self.fail_forget_with:
            return Err(self.fail_forget_with)
        self.undelivered.append(posting)
        for source_id in self.sources_by_key.get((posting.kind, posting.source_key), ()):
            self.by_source.get(source_id, {}).pop(posting.external_id, None)
        return Ok(None)


@dataclass
class StubAdapter:
    result: Result[Listing, CrawlError]

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        return self.result


@dataclass
class RecordingPublisher:
    postings: list[tuple[Source, tuple[Posting, ...]]] = field(default_factory=list)
    crawled_at: list[datetime] = field(default_factory=list)
    completed: list[CrawlCompleted] = field(default_factory=list)
    requested: list[CrawlRequested] = field(default_factory=list)
    fail_with: PublishFailed | None = None

    async def publish_postings(
        self, source: Source, postings: tuple[Posting, ...], crawled_at: datetime
    ) -> Result[None, PublishFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        self.postings.append((source, postings))
        self.crawled_at.append(crawled_at)
        return Ok(None)

    async def publish_crawl_completed(self, event: CrawlCompleted) -> Result[None, PublishFailed]:
        self.completed.append(event)
        return Ok(None)

    async def publish_crawl_requested(self, event: CrawlRequested) -> Result[None, PublishFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        self.requested.append(event)
        return Ok(None)


@dataclass
class StubPageFetcher:
    pages: dict[str, Result[str, FetchError]]

    async def fetch_text(self, url: str) -> Result[str, FetchError]:
        return self.pages[url]


@dataclass
class InMemoryAdapterSettingsRepository:
    stored: dict[str, dict[str, object]] = field(default_factory=dict)
    fail_with: StorageFailed | None = None

    async def load_all(self) -> Result[dict[str, dict[str, object]], StorageFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        return Ok({kind: dict(values) for kind, values in self.stored.items()})

    async def load(self, kind: str) -> Result[dict[str, object], StorageFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        return Ok(dict(self.stored.get(kind, {})))

    async def save(self, kind: str, updates: SettingValues) -> Result[None, StorageFailed]:
        if self.fail_with:
            return Err(self.fail_with)
        self.stored.setdefault(kind, {}).update(updates)
        return Ok(None)


@dataclass
class FixedAdapters:
    by_kind: dict[SourceKind, SourceAdapter] = field(default_factory=dict)

    async def get(self, kind: SourceKind) -> Result[SourceAdapter, AdapterError]:
        adapter = self.by_kind.get(kind)
        return Ok(adapter) if adapter else Err(AdapterNotAvailable(kind))


@dataclass
class FakeTimer:
    now: float = 1000.0
    slept: list[float] = field(default_factory=list)

    def monotonic(self) -> float:
        return self.now

    async def sleep(self, seconds: float) -> None:
        self.slept.append(round(seconds, 3))
        self.now += seconds
        await asyncio.sleep(0)


@dataclass
class ScriptedJobMatcher:
    """Answers `send` and `ready` from scripts; when a script runs out it answers Ok."""

    sends: list[Result[None, DeliveryError]] = field(default_factory=list)
    probes: list[Result[None, ProbeError]] = field(default_factory=list)
    sent: list[tuple[str, bytes]] = field(default_factory=list)
    probed: int = 0

    async def send(self, path: str, body: bytes) -> Result[None, DeliveryError]:
        self.sent.append((path, body))
        return self.sends.pop(0) if self.sends else Ok(None)

    async def ready(self) -> Result[None, ProbeError]:
        self.probed += 1
        return self.probes.pop(0) if self.probes else Ok(None)


class CapturingExchange:
    def __init__(self) -> None:
        self.sent: list[tuple[str, aio_pika.Message]] = []

    async def publish(self, message: aio_pika.Message, routing_key: str) -> object:
        self.sent.append((routing_key, message))
        return None


class BrokenExchange:
    async def publish(self, message: aio_pika.Message, routing_key: str) -> object:
        raise AMQPConnectionError("broker gone")


class FakeIncomingMessage:
    def __init__(self, body: bytes, encoding: str | None = None) -> None:
        self.body = body
        self.content_encoding = encoding
        self.message_id: str | None = None
        self.headers: dict[str, object] = {"x-attempt": 0}
        self.settled: str | None = None

    @asynccontextmanager
    async def process(
        self, requeue: bool = False, ignore_processed: bool = False
    ) -> AsyncIterator[None]:
        yield
        if self.settled is None:
            self.settled = "ack"

    async def nack(self, requeue: bool = True) -> None:
        self.settled = f"nack requeue={requeue}"


@dataclass
class FixedReadiness:
    fail_with: StorageFailed | None = None

    async def check(self) -> Result[None, StorageFailed]:
        return Err(self.fail_with) if self.fail_with else Ok(None)


@dataclass
class PublicResolver:
    """Resolves every host to a public address, or to the one given for it."""

    overrides: dict[str, tuple[str, ...]] = field(default_factory=dict)

    async def addresses(self, host: str, port: int) -> tuple[str, ...]:
        return self.overrides.get(host, ("93.184.216.34",))


def mock_transport(handler: Callable[[httpx.Request], httpx.Response]) -> httpx.MockTransport:
    """httpx reads a `Response(content=...)` at construction time, decoding its
    content-encoding. HttpClient reads raw streams, so hand it the body as a stream."""

    def streaming(request: httpx.Request) -> httpx.Response:
        response = handler(request)
        if not response.is_stream_consumed:
            return response
        headers = [(k, v) for k, v in response.headers.multi_items() if k != "content-encoding"]
        return httpx.Response(
            response.status_code, headers=headers, stream=httpx.ByteStream(response.content)
        )

    return httpx.MockTransport(streaming)
