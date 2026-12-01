import re
from collections.abc import Callable
from dataclasses import dataclass, field, replace
from datetime import datetime, timedelta
from enum import StrEnum

from job_ingestor.domain.errors import InvalidSourceConfig
from job_ingestor.domain.patterns import location_filter_problem, pattern_problem
from job_ingestor.domain.result import Err, Ok, Result


class SourceKind(StrEnum):
    GREENHOUSE = "greenhouse"
    LEVER = "lever"
    ASHBY = "ashby"
    WORKDAY = "workday"
    SMARTRECRUITERS = "smartrecruiters"
    WORKABLE = "workable"
    RECRUITEE = "recruitee"
    PERSONIO = "personio"
    BAMBOOHR = "bamboohr"
    TEAMTAILOR = "teamtailor"
    BREEZY = "breezy"
    PINPOINT = "pinpoint"
    JOBSCZ = "jobscz"
    REMOTIVE = "remotive"
    REMOTEOK = "remoteok"
    ARBEITNOW = "arbeitnow"
    RSS = "rss"
    JSONLD = "jsonld"
    SITEMAP = "sitemap"


DEFAULT_CRAWL_INTERVAL = timedelta(hours=6)
MIN_CRAWL_INTERVAL = timedelta(minutes=15)
MAX_CRAWL_INTERVAL = timedelta(days=30)
MAX_PAGES = 1000
MAX_PAGE_URLS = 100
FAILURE_BACKOFF_BASE = timedelta(minutes=5)
# 5 min * 2**20 is ten years, past any crawl interval; more doublings overflow timedelta.
MAX_BACKOFF_DOUBLINGS = 20

_SLUG_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}")
_HOST_RE = re.compile(r"[a-z0-9.-]+\.[a-z]{2,}")


@dataclass(frozen=True, slots=True)
class SourceSettings:
    location_filter: str | None = None
    source_key: str | None = None
    host: str | None = None
    site: str | None = None
    search_text: str | None = None
    locality: str | None = None
    category: str | None = None
    max_pages: int | None = None
    feed_url: str | None = None
    page_urls: tuple[str, ...] = ()
    sitemap_url: str | None = None
    url_pattern: str | None = None


@dataclass(frozen=True, slots=True)
class SourceDraft:
    kind: SourceKind
    slug: str
    settings: SourceSettings = field(default_factory=SourceSettings)
    crawl_interval: timedelta = DEFAULT_CRAWL_INTERVAL


@dataclass(frozen=True, slots=True)
class CrawlSchedule:
    next_crawl_at: datetime
    last_success_at: datetime | None = None
    consecutive_failures: int = 0
    last_error: str | None = None
    last_attempt_at: datetime | None = None
    last_failure_at: datetime | None = None
    last_listed: int | None = None
    # set while a planner lease is out, so a manual crawl request cannot start a second crawl
    leased_until: datetime | None = None
    # counts the leases taken; a crawl request carries the one it was published for
    lease_token: int = 0

    def leased_at(self, now: datetime) -> bool:
        return self.leased_until is not None and self.leased_until > now


@dataclass(frozen=True, slots=True)
class Source:
    id: int
    kind: SourceKind
    slug: str
    settings: SourceSettings
    crawl_interval: timedelta
    enabled: bool
    schedule: CrawlSchedule

    @property
    def key(self) -> str:
        return self.settings.source_key or self.slug


def validate_draft(draft: SourceDraft) -> Result[SourceDraft, InvalidSourceConfig]:
    checks = (
        _check_slug,
        _check_interval,
        _check_location_filter,
        _check_url_pattern,
        _check_kind_settings,
    )
    for check in checks:
        error = check(draft)
        if error is not None:
            return Err(error)
    return Ok(draft)


def _check_slug(draft: SourceDraft) -> InvalidSourceConfig | None:
    if _SLUG_RE.fullmatch(draft.slug):
        return None
    return InvalidSourceConfig("slug", "letters, digits, '.', '_' or '-', at most 100 chars")


def _check_interval(draft: SourceDraft) -> InvalidSourceConfig | None:
    if MIN_CRAWL_INTERVAL <= draft.crawl_interval <= MAX_CRAWL_INTERVAL:
        return None
    return InvalidSourceConfig(
        "crawl_interval", f"between {MIN_CRAWL_INTERVAL} and {MAX_CRAWL_INTERVAL}"
    )


def _check_location_filter(draft: SourceDraft) -> InvalidSourceConfig | None:
    return _check_pattern(
        "location_filter", draft.settings.location_filter, location_filter_problem
    )


def _check_url_pattern(draft: SourceDraft) -> InvalidSourceConfig | None:
    return _check_pattern("url_pattern", draft.settings.url_pattern, pattern_problem)


def _check_pattern(
    field_name: str, pattern: str | None, problem_of: Callable[[str], str | None]
) -> InvalidSourceConfig | None:
    problem = None if pattern is None else problem_of(pattern)
    return None if problem is None else InvalidSourceConfig(field_name, problem)


def _check_kind_settings(draft: SourceDraft) -> InvalidSourceConfig | None:
    settings = draft.settings
    match draft.kind:
        case SourceKind.WORKDAY if not (settings.host and settings.site):
            return InvalidSourceConfig("host", "workday needs host and site")
        case SourceKind.RSS if not _is_http_url(settings.feed_url):
            return InvalidSourceConfig("feed_url", "rss needs an http(s) feed_url")
        case SourceKind.JSONLD if not 0 < len(settings.page_urls) <= MAX_PAGE_URLS:
            return InvalidSourceConfig("page_urls", f"jsonld needs 1 to {MAX_PAGE_URLS} page urls")
        case SourceKind.JSONLD if not all(_is_http_url(u) for u in settings.page_urls):
            return InvalidSourceConfig("page_urls", "every page url must be http(s)")
        case SourceKind.SITEMAP if not _is_http_url(settings.sitemap_url):
            return InvalidSourceConfig("sitemap_url", "sitemap needs an http(s) sitemap_url")
        case _ if settings.host is not None and not _HOST_RE.fullmatch(settings.host):
            return InvalidSourceConfig("host", "not a host name")
        case _ if settings.max_pages is not None and not 0 < settings.max_pages <= MAX_PAGES:
            return InvalidSourceConfig("max_pages", f"between 1 and {MAX_PAGES}")
    return None


def _is_http_url(value: str | None) -> bool:
    return bool(value and re.match(r"^https?://[^\s/]+", value))


def schedule_after_success(
    schedule: CrawlSchedule, now: datetime, interval: timedelta, listed: int
) -> CrawlSchedule:
    return replace(
        schedule,
        next_crawl_at=now + interval,
        last_success_at=now,
        last_attempt_at=now,
        consecutive_failures=0,
        last_error=None,
        last_listed=listed,
        leased_until=None,
    )


def schedule_after_failure(
    schedule: CrawlSchedule,
    now: datetime,
    interval: timedelta,
    error: str,
    retry_after_s: float | None = None,
    foreign_host: bool = False,
) -> CrawlSchedule:
    """A Retry-After the source's own host sent is honoured up to the longest crawl interval;
    one from a foreign host (a page elsewhere, a redirect target) only up to this source's
    interval, so a third party cannot suspend the source for weeks."""
    failures = schedule.consecutive_failures + 1
    doublings = min(failures - 1, MAX_BACKOFF_DOUBLINGS)
    backoff = min(interval, FAILURE_BACKOFF_BASE * 2**doublings)
    if retry_after_s is not None:
        longest = interval if foreign_host else MAX_CRAWL_INTERVAL
        wait = min(longest.total_seconds(), retry_after_s)
        backoff = max(backoff, timedelta(seconds=wait))
    return replace(
        schedule,
        next_crawl_at=now + backoff,
        consecutive_failures=failures,
        last_error=error[:500],
        last_attempt_at=now,
        last_failure_at=now,
        leased_until=None,
    )


def schedule_lease(schedule: CrawlSchedule, now: datetime, lease: timedelta) -> CrawlSchedule:
    return replace(
        schedule,
        next_crawl_at=now + lease,
        leased_until=now + lease,
        lease_token=schedule.lease_token + 1,
    )


def holds_lease(schedule: CrawlSchedule, lease_token: int) -> bool:
    return schedule.leased_until is not None and schedule.lease_token == lease_token


def renew_lease(
    schedule: CrawlSchedule, lease_token: int, now: datetime, lease: timedelta
) -> CrawlSchedule | None:
    """A crawl starts a full lease from now, so neither the planner nor a manual request
    starts another one while it runs; None when the request's lease is no longer out."""
    if not holds_lease(schedule, lease_token):
        return None
    return replace(schedule, next_crawl_at=now + lease, leased_until=now + lease)
