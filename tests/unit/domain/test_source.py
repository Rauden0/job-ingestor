from datetime import UTC, datetime, timedelta

import pytest

from job_ingestor.domain.errors import InvalidSourceConfig
from job_ingestor.domain.result import Err, Ok
from job_ingestor.domain.source import (
    MAX_CRAWL_INTERVAL,
    MAX_PAGES,
    CrawlSchedule,
    Source,
    SourceDraft,
    SourceKind,
    SourceSettings,
    holds_lease,
    renew_lease,
    schedule_after_failure,
    schedule_after_success,
    schedule_lease,
    validate_draft,
)

NOW = datetime(2026, 11, 25, 12, tzinfo=UTC)


def field_of(draft: SourceDraft) -> str:
    result = validate_draft(draft)
    assert isinstance(result, Err)
    return result.error.field


def test_validate_draft_accepts_minimal_greenhouse_source() -> None:
    draft = SourceDraft(SourceKind.GREENHOUSE, "jamf")
    assert validate_draft(draft) == Ok(draft)


@pytest.mark.parametrize("slug", ["", "has space", "x" * 101, "-leading"])
def test_validate_draft_rejects_bad_slug(slug: str) -> None:
    assert field_of(SourceDraft(SourceKind.LEVER, slug)) == "slug"


def test_validate_draft_rejects_too_short_interval() -> None:
    draft = SourceDraft(SourceKind.LEVER, "x", crawl_interval=timedelta(minutes=1))
    assert field_of(draft) == "crawl_interval"


def test_validate_draft_rejects_slug_with_trailing_newline() -> None:
    assert field_of(SourceDraft(SourceKind.LEVER, "acme\n")) == "slug"


def test_validate_draft_rejects_crawl_interval_over_the_maximum() -> None:
    draft = SourceDraft(SourceKind.LEVER, "x", crawl_interval=MAX_CRAWL_INTERVAL * 2)
    assert field_of(draft) == "crawl_interval"


def test_validate_draft_rejects_invalid_location_regex() -> None:
    draft = SourceDraft(SourceKind.LEVER, "x", SourceSettings(location_filter="(brno"))
    assert field_of(draft) == "location_filter"


@pytest.mark.parametrize(
    ("kind", "settings", "field"),
    [
        (SourceKind.WORKDAY, SourceSettings(host="nxp.wd3.myworkdayjobs.com"), "host"),
        (SourceKind.WORKDAY, SourceSettings(host="not a host", site="careers"), "host"),
        (SourceKind.RSS, SourceSettings(feed_url="ftp://x"), "feed_url"),
        (SourceKind.JSONLD, SourceSettings(), "page_urls"),
        (SourceKind.JSONLD, SourceSettings(page_urls=("https://a.cz", "nope")), "page_urls"),
        (SourceKind.JOBSCZ, SourceSettings(max_pages=0), "max_pages"),
        (SourceKind.JOBSCZ, SourceSettings(max_pages=MAX_PAGES + 1), "max_pages"),
        (SourceKind.TEAMTAILOR, SourceSettings(host="x/y?z"), "host"),
        (SourceKind.TEAMTAILOR, SourceSettings(host="acme.teamtailor.com\n"), "host"),
        (SourceKind.JSONLD, SourceSettings(page_urls=("https://a.cz",) * 101), "page_urls"),
    ],
)
def test_validate_draft_checks_kind_specific_settings(
    kind: SourceKind, settings: SourceSettings, field: str
) -> None:
    assert field_of(SourceDraft(kind, "x", settings)) == field


def test_validate_draft_error_is_typed() -> None:
    result = validate_draft(SourceDraft(SourceKind.RSS, "x"))
    assert isinstance(result, Err)
    assert isinstance(result.error, InvalidSourceConfig)


def test_schedule_after_success_resets_failures_and_keeps_last_failure() -> None:
    failed = CrawlSchedule(NOW, consecutive_failures=2, last_error="boom", last_failure_at=NOW)
    schedule = schedule_after_success(failed, NOW, timedelta(hours=6), listed=12)
    assert schedule == CrawlSchedule(
        NOW + timedelta(hours=6),
        last_success_at=NOW,
        last_attempt_at=NOW,
        last_failure_at=NOW,
        last_listed=12,
    )


def test_schedule_after_failure_records_attempt() -> None:
    schedule = schedule_after_failure(CrawlSchedule(NOW), NOW, timedelta(hours=1), "boom")
    assert (schedule.last_attempt_at, schedule.last_failure_at) == (NOW, NOW)


def test_schedule_after_failure_backs_off_exponentially_up_to_interval() -> None:
    interval = timedelta(hours=1)
    schedule = CrawlSchedule(NOW)
    delays = []
    for _ in range(6):
        schedule = schedule_after_failure(schedule, NOW, interval, "boom")
        delays.append(schedule.next_crawl_at - NOW)
    assert delays[:4] == [timedelta(minutes=m) for m in (5, 10, 20, 40)]
    assert delays[4:] == [interval, interval]
    assert schedule.consecutive_failures == 6
    assert schedule.last_error == "boom"


@pytest.mark.parametrize("previous", [38, 39, 40, 1_000, 2**31])
def test_schedule_after_failure_does_not_overflow_after_many_failures(previous: int) -> None:
    interval = timedelta(days=30)
    schedule = CrawlSchedule(NOW, consecutive_failures=previous)
    after = schedule_after_failure(schedule, NOW, interval, "boom")
    assert after.next_crawl_at == NOW + interval
    assert after.consecutive_failures == previous + 1


def test_schedule_after_failure_waits_at_least_retry_after() -> None:
    schedule = schedule_after_failure(
        CrawlSchedule(NOW), NOW, timedelta(hours=6), "429", retry_after_s=3600
    )
    assert schedule.next_crawl_at == NOW + timedelta(hours=1)


def test_schedule_after_failure_keeps_longer_backoff_over_short_retry_after() -> None:
    schedule = CrawlSchedule(NOW, consecutive_failures=3)
    after = schedule_after_failure(schedule, NOW, timedelta(hours=6), "429", retry_after_s=1)
    assert after.next_crawl_at == NOW + timedelta(minutes=40)


@pytest.mark.parametrize("retry_after_s", [1e12, float("inf")])
def test_schedule_after_failure_caps_retry_after_at_the_longest_interval(
    retry_after_s: float,
) -> None:
    schedule = schedule_after_failure(
        CrawlSchedule(NOW), NOW, timedelta(hours=1), "429", retry_after_s=retry_after_s
    )
    assert schedule.next_crawl_at == NOW + MAX_CRAWL_INTERVAL


def test_schedule_after_failure_truncates_error() -> None:
    schedule = schedule_after_failure(CrawlSchedule(NOW), NOW, timedelta(hours=1), "x" * 900)
    assert schedule.last_error is not None
    assert len(schedule.last_error) == 500


def test_schedule_lease_moves_next_crawl() -> None:
    leased = schedule_lease(CrawlSchedule(NOW, consecutive_failures=2), NOW, timedelta(minutes=10))
    assert leased.next_crawl_at == NOW + timedelta(minutes=10)
    assert leased.consecutive_failures == 2


def test_every_lease_gets_a_new_token() -> None:
    first = schedule_lease(CrawlSchedule(NOW), NOW, timedelta(minutes=10))
    second = schedule_lease(first, NOW + timedelta(minutes=10), timedelta(minutes=10))
    assert (first.lease_token, second.lease_token) == (1, 2)
    assert holds_lease(second, 2)
    assert not holds_lease(second, 1)


def test_finished_crawl_gives_its_lease_up() -> None:
    leased = schedule_lease(CrawlSchedule(NOW), NOW, timedelta(minutes=10))
    done = schedule_after_success(leased, NOW, timedelta(hours=6), listed=1)
    assert not holds_lease(done, leased.lease_token)


def test_renew_lease_starts_a_full_lease_from_now() -> None:
    leased = schedule_lease(CrawlSchedule(NOW), NOW, timedelta(minutes=15))
    later = NOW + timedelta(minutes=20)

    renewed = renew_lease(leased, leased.lease_token, later, timedelta(minutes=15))

    assert renewed is not None
    assert renewed.leased_until == renewed.next_crawl_at == later + timedelta(minutes=15)
    assert renewed.lease_token == leased.lease_token


def test_renew_lease_refuses_a_replaced_lease() -> None:
    first = schedule_lease(CrawlSchedule(NOW), NOW, timedelta(minutes=15))
    second = schedule_lease(first, NOW + timedelta(minutes=15), timedelta(minutes=15))
    assert renew_lease(second, first.lease_token, NOW, timedelta(minutes=15)) is None


def make_source(enabled: bool, next_crawl_at: datetime) -> Source:
    return Source(
        1,
        SourceKind.ASHBY,
        "kiwi",
        SourceSettings(),
        timedelta(hours=6),
        enabled,
        CrawlSchedule(next_crawl_at),
    )


def test_source_key_defaults_to_slug() -> None:
    source = make_source(True, NOW)
    assert source.key == "kiwi"
    keyed = Source(
        2,
        SourceKind.JOBSCZ,
        "python-brno",
        SourceSettings(source_key="jobs.cz"),
        timedelta(hours=6),
        True,
        CrawlSchedule(NOW),
    )
    assert keyed.key == "jobs.cz"


def test_sitemap_needs_url_and_valid_pattern() -> None:
    missing = validate_draft(SourceDraft(SourceKind.SITEMAP, "sap"))
    broken = validate_draft(
        SourceDraft(
            SourceKind.SITEMAP,
            "sap",
            SourceSettings(sitemap_url="https://jobs.sap.com/sitemap.xml", url_pattern="("),
        )
    )
    assert isinstance(missing, Err) and missing.error.field == "sitemap_url"
    assert isinstance(broken, Err) and broken.error.field == "url_pattern"


def test_a_foreign_host_cannot_push_the_next_crawl_past_the_interval() -> None:
    after = schedule_after_failure(
        CrawlSchedule(NOW),
        NOW,
        timedelta(hours=6),
        "429",
        retry_after_s=30 * 24 * 3600,
        foreign_host=True,
    )
    assert after.next_crawl_at == NOW + timedelta(hours=6)
