from dataclasses import asdict
from datetime import datetime, timedelta
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, HttpUrl

from job_ingestor.application.adapter_settings import AdapterSettingsView
from job_ingestor.domain.adapter_settings import CountSetting, SettingSpec, TemplateSetting
from job_ingestor.domain.health import SourceHealth, source_health
from job_ingestor.domain.source import (
    DEFAULT_CRAWL_INTERVAL,
    MAX_CRAWL_INTERVAL,
    Source,
    SourceDraft,
    SourceKind,
    SourceSettings,
)


class SettingsBody(BaseModel):
    model_config = ConfigDict(extra="forbid")

    location_filter: str | None = None
    source_key: str | None = None
    host: str | None = None
    site: str | None = None
    search_text: str | None = None
    locality: str | None = None
    category: str | None = None
    max_pages: int | None = None
    feed_url: str | None = None
    page_urls: list[str] = Field(default_factory=list)
    sitemap_url: str | None = None
    url_pattern: str | None = None

    def to_domain(self) -> SourceSettings:
        return SourceSettings(**{**self.model_dump(), "page_urls": tuple(self.page_urls)})

    @classmethod
    def from_domain(cls, settings: SourceSettings) -> "SettingsBody":
        return cls(**{**asdict(settings), "page_urls": list(settings.page_urls)})


class SourceIn(BaseModel):
    model_config = ConfigDict(extra="forbid")

    kind: SourceKind
    slug: str
    settings: SettingsBody = Field(default_factory=SettingsBody)
    # bounded here too: timedelta overflows long before an int does
    crawl_interval_s: int = Field(
        default=int(DEFAULT_CRAWL_INTERVAL.total_seconds()),
        ge=0,
        le=int(MAX_CRAWL_INTERVAL.total_seconds()),
    )

    def to_domain(self) -> SourceDraft:
        return SourceDraft(
            kind=self.kind,
            slug=self.slug,
            settings=self.settings.to_domain(),
            crawl_interval=timedelta(seconds=self.crawl_interval_s),
        )


class SourceOut(BaseModel):
    id: int
    kind: SourceKind
    slug: str
    key: str
    settings: SettingsBody
    crawl_interval_s: int
    enabled: bool
    next_crawl_at: datetime
    last_success_at: datetime | None
    consecutive_failures: int
    last_error: str | None
    last_attempt_at: datetime | None
    last_failure_at: datetime | None
    last_listed: int | None
    leased_until: datetime | None
    health: SourceHealth

    @classmethod
    def from_domain(cls, source: Source, now: datetime) -> "SourceOut":
        schedule = source.schedule
        return cls(
            id=source.id,
            kind=source.kind,
            slug=source.slug,
            key=source.key,
            settings=SettingsBody.from_domain(source.settings),
            crawl_interval_s=int(source.crawl_interval.total_seconds()),
            enabled=source.enabled,
            next_crawl_at=schedule.next_crawl_at,
            last_success_at=schedule.last_success_at,
            consecutive_failures=schedule.consecutive_failures,
            last_error=schedule.last_error,
            last_attempt_at=schedule.last_attempt_at,
            last_failure_at=schedule.last_failure_at,
            last_listed=schedule.last_listed,
            leased_until=schedule.leased_until,
            health=source_health(source, now),
        )


class DiscoverIn(BaseModel):
    url: HttpUrl


class DiscoverOut(BaseModel):
    registered: list[SourceOut]
    skipped: list[str]


class SettingSpecOut(BaseModel):
    name: str
    type: Literal["template", "count"]
    placeholders: list[str]

    @classmethod
    def from_domain(cls, spec: SettingSpec) -> "SettingSpecOut":
        match spec:
            case TemplateSetting(name, placeholders):
                return cls(name=name, type="template", placeholders=sorted(placeholders))
            case CountSetting(name):
                return cls(name=name, type="count", placeholders=[])


class AdapterSettingsOut(BaseModel):
    kind: SourceKind
    usable: bool
    problem: str | None
    settings: dict[str, object]
    required: list[SettingSpecOut]

    @classmethod
    def from_domain(cls, view: AdapterSettingsView) -> "AdapterSettingsOut":
        problem = view.problem
        return cls(
            kind=view.kind,
            usable=view.usable,
            problem=f"{problem.name}: {problem.reason}" if problem else None,
            settings=dict(view.settings),
            required=[SettingSpecOut.from_domain(spec) for spec in view.specs],
        )
