from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True, slots=True)
class IngestError:
    @property
    def message(self) -> str:
        return repr(self)


@dataclass(frozen=True, slots=True)
class InvalidSourceConfig(IngestError):
    field: str
    reason: str


@dataclass(frozen=True, slots=True)
class SourceNotFound(IngestError):
    source_id: int


@dataclass(frozen=True, slots=True)
class CrawlInProgress(IngestError):
    source_id: int
    leased_until: datetime


@dataclass(frozen=True, slots=True)
class CrawlSuperseded(IngestError):
    """The crawl request's lease is no longer out: a newer lease replaced it, or the crawl it
    asked for has finished."""

    source_id: int
    lease_token: int


@dataclass(frozen=True, slots=True)
class SourceDisabled(IngestError):
    source_id: int


@dataclass(frozen=True, slots=True)
class SourceAlreadyRegistered(IngestError):
    kind: str
    slug: str


@dataclass(frozen=True, slots=True)
class SourceNotDetected(IngestError):
    url: str


@dataclass(frozen=True, slots=True)
class AdapterNotAvailable(IngestError):
    kind: str


@dataclass(frozen=True, slots=True)
class InvalidAdapterSetting(IngestError):
    kind: str
    name: str
    reason: str


@dataclass(frozen=True, slots=True)
class FetchFailed(IngestError):
    url: str
    status: int | None
    reason: str


@dataclass(frozen=True, slots=True)
class RateLimited(IngestError):
    url: str
    retry_after_s: float
    # the 429 came from a host that is not the source's own API, feed or sitemap host
    foreign_host: bool = False


@dataclass(frozen=True, slots=True)
class ParseFailed(IngestError):
    source: str
    reason: str


@dataclass(frozen=True, slots=True)
class PublishFailed(IngestError):
    reason: str


@dataclass(frozen=True, slots=True)
class StorageFailed(IngestError):
    reason: str


@dataclass(frozen=True, slots=True)
class DeliveryRejected(IngestError):
    status: int
    reason: str


@dataclass(frozen=True, slots=True)
class DeliveryFailed(IngestError):
    status: int | None
    reason: str
    retry_after_s: float | None = None


@dataclass(frozen=True, slots=True)
class DeliveryUnauthorized(IngestError):
    """JobMatcher refuses our ingest token (401, 403): our deployment's fault, never the
    event's."""

    status: int
    reason: str


@dataclass(frozen=True, slots=True)
class ForwardingPaused(IngestError):
    waited_s: float


type FetchError = FetchFailed | RateLimited
type ProbeError = DeliveryFailed | DeliveryUnauthorized
type DeliveryError = DeliveryRejected | ProbeError
type CrawlError = (
    FetchFailed
    | RateLimited
    | ParseFailed
    | AdapterNotAvailable
    | InvalidAdapterSetting
    | InvalidSourceConfig
)
