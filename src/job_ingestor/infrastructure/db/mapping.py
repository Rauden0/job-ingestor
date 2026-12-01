from collections.abc import Mapping
from dataclasses import asdict
from datetime import timedelta
from typing import Any

from job_ingestor.domain.source import CrawlSchedule, Source, SourceKind, SourceSettings


def settings_to_json(settings: SourceSettings) -> dict[str, object]:
    raw = asdict(settings)
    return {key: _jsonable(value) for key, value in raw.items() if value not in (None, ())}


def _jsonable(value: object) -> object:
    return list(value) if isinstance(value, tuple) else value


def settings_from_json(raw: Mapping[str, Any]) -> SourceSettings:
    known = {key: raw[key] for key in SourceSettings.__dataclass_fields__ if key in raw}
    page_urls = tuple(known.pop("page_urls", ()))
    return SourceSettings(**known, page_urls=page_urls)


def row_to_source(row: Mapping[str, Any]) -> Source:
    return Source(
        id=row["id"],
        kind=SourceKind(row["kind"]),
        slug=row["slug"],
        settings=settings_from_json(row["settings"]),
        crawl_interval=timedelta(seconds=row["crawl_interval_s"]),
        enabled=row["enabled"],
        schedule=CrawlSchedule(
            next_crawl_at=row["next_crawl_at"],
            last_success_at=row["last_success_at"],
            consecutive_failures=row["consecutive_failures"],
            last_error=row["last_error"],
            last_attempt_at=row["last_attempt_at"],
            last_failure_at=row["last_failure_at"],
            last_listed=row["last_listed"],
            leased_until=row["leased_until"],
            lease_token=row["lease_token"],
        ),
    )


def schedule_to_row(schedule: CrawlSchedule) -> dict[str, object]:
    """Without `lease_token`: only taking a lease changes it."""
    return {
        "next_crawl_at": schedule.next_crawl_at,
        "last_success_at": schedule.last_success_at,
        "consecutive_failures": schedule.consecutive_failures,
        "last_error": schedule.last_error,
        "last_attempt_at": schedule.last_attempt_at,
        "last_failure_at": schedule.last_failure_at,
        "last_listed": schedule.last_listed,
        "leased_until": schedule.leased_until,
    }
