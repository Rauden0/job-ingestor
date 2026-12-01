from datetime import datetime, timedelta

import pytest

from job_ingestor.domain.health import SourceHealth, health_summary, source_health
from job_ingestor.domain.source import CrawlSchedule, Source, SourceKind, SourceSettings
from tests.unit.fakes import NOW


def make_source(
    enabled: bool = True,
    *,
    consecutive_failures: int = 0,
    last_success_at: datetime | None = None,
    last_listed: int | None = None,
) -> Source:
    return Source(
        id=1,
        kind=SourceKind.LEVER,
        slug="acme",
        settings=SourceSettings(),
        crawl_interval=timedelta(hours=6),
        enabled=enabled,
        schedule=CrawlSchedule(
            NOW,
            last_success_at=last_success_at,
            consecutive_failures=consecutive_failures,
            last_listed=last_listed,
        ),
    )


@pytest.mark.parametrize(
    ("source", "expected"),
    [
        (make_source(enabled=False, consecutive_failures=5), SourceHealth.DISABLED),
        (make_source(consecutive_failures=3), SourceHealth.FAILING),
        (make_source(consecutive_failures=1, last_success_at=NOW), SourceHealth.DEGRADED),
        (make_source(), SourceHealth.PENDING),
        (make_source(last_success_at=NOW - timedelta(hours=19)), SourceHealth.STALE),
        (make_source(last_success_at=NOW, last_listed=0), SourceHealth.EMPTY),
        (make_source(last_success_at=NOW, last_listed=4), SourceHealth.HEALTHY),
    ],
)
def test_source_health(source: Source, expected: SourceHealth) -> None:
    assert source_health(source, NOW) is expected


def test_health_summary_counts_every_state() -> None:
    sources = [make_source(consecutive_failures=4), make_source(consecutive_failures=3)]
    summary = health_summary(sources, NOW)
    assert summary[SourceHealth.FAILING] == 2
    assert summary[SourceHealth.HEALTHY] == 0
    assert len(summary) == len(SourceHealth)
