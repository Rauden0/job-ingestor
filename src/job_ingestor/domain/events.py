from dataclasses import dataclass
from datetime import datetime

from job_ingestor.domain.source import SourceKind


@dataclass(frozen=True, slots=True)
class CrawlRequested:
    source_id: int
    # the planner's lease for this request; 0, every source's token before its first lease,
    # is also what a request from before lease tokens carries
    lease_token: int = 0
    requested_at: datetime | None = None


@dataclass(frozen=True, slots=True)
class CrawlCompleted:
    source_kind: SourceKind
    source_key: str
    # The source that produced the listing (its slug). Sources sharing a `source_key` each
    # list only their own search, so JobMatcher closes a job only when no scope lists it.
    scope: str
    external_ids: tuple[str, ...]
    complete: bool
    crawled_at: datetime
