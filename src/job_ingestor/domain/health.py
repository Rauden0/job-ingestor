from collections import Counter
from collections.abc import Iterable
from datetime import datetime
from enum import StrEnum

from job_ingestor.domain.source import Source

FAILING_AFTER = 3
STALE_AFTER_INTERVALS = 3


class SourceHealth(StrEnum):
    HEALTHY = "healthy"
    PENDING = "pending"
    EMPTY = "empty"
    DEGRADED = "degraded"
    STALE = "stale"
    FAILING = "failing"
    DISABLED = "disabled"


def source_health(source: Source, now: datetime) -> SourceHealth:
    schedule = source.schedule
    if not source.enabled:
        return SourceHealth.DISABLED
    if schedule.consecutive_failures >= FAILING_AFTER:
        return SourceHealth.FAILING
    if schedule.consecutive_failures > 0:
        return SourceHealth.DEGRADED
    if schedule.last_success_at is None:
        return SourceHealth.PENDING
    if now - schedule.last_success_at > source.crawl_interval * STALE_AFTER_INTERVALS:
        return SourceHealth.STALE
    if schedule.last_listed == 0:
        return SourceHealth.EMPTY
    return SourceHealth.HEALTHY


def health_summary(sources: Iterable[Source], now: datetime) -> dict[SourceHealth, int]:
    counts = Counter(source_health(source, now) for source in sources)
    return {health: counts[health] for health in SourceHealth}
