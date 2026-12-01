from datetime import timedelta

from job_ingestor.domain.source import CrawlSchedule, SourceKind, SourceSettings
from job_ingestor.infrastructure.db.mapping import (
    row_to_source,
    schedule_to_row,
    settings_from_json,
    settings_to_json,
)
from tests.unit.fakes import NOW


def test_settings_round_trip_drops_empty_values() -> None:
    settings = SourceSettings(location_filter="brno", page_urls=("https://a.cz",))
    raw = settings_to_json(settings)
    assert raw == {"location_filter": "brno", "page_urls": ["https://a.cz"]}
    assert settings_from_json(raw) == settings


def test_settings_from_json_ignores_unknown_keys() -> None:
    assert settings_from_json({"host": "x.io", "legacy": 1}) == SourceSettings(host="x.io")


def test_row_to_source_builds_schedule() -> None:
    row = {
        "id": 3,
        "kind": "lever",
        "slug": "acme",
        "settings": {},
        "crawl_interval_s": 3600,
        "enabled": True,
        "next_crawl_at": NOW,
        "last_success_at": None,
        "consecutive_failures": 2,
        "last_error": "boom",
        "last_attempt_at": NOW,
        "last_failure_at": NOW,
        "last_listed": None,
        "leased_until": None,
        "lease_token": 7,
    }
    source = row_to_source(row)
    assert source.kind is SourceKind.LEVER
    assert source.crawl_interval == timedelta(hours=1)
    assert source.schedule == CrawlSchedule(
        NOW, None, 2, "boom", last_attempt_at=NOW, last_failure_at=NOW, lease_token=7
    )


def test_schedule_to_row_never_writes_the_lease_token() -> None:
    """Only taking a lease moves the token; a crawl saving its schedule must not put back
    the token it started with."""
    assert schedule_to_row(CrawlSchedule(NOW, lease_token=3)) == {
        "next_crawl_at": NOW,
        "last_success_at": None,
        "consecutive_failures": 0,
        "last_error": None,
        "last_attempt_at": None,
        "last_failure_at": None,
        "last_listed": None,
        "leased_until": None,
    }
