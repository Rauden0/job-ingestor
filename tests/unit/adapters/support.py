import importlib.util
from collections.abc import Callable
from datetime import timedelta
from pathlib import Path
from typing import Any

import httpx

from job_ingestor.application.ports import SourceAdapter
from job_ingestor.domain.posting import Listing
from job_ingestor.domain.result import Result
from job_ingestor.domain.source import CrawlSchedule, Source, SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.registry import BLUEPRINTS, RegistryAdapterFactory
from job_ingestor.infrastructure.http import FetchLimits, HostThrottle, HttpClient, UrlGuard
from tests.unit.fakes import NOW, PublicResolver, mock_transport


def make_source(
    kind: SourceKind, slug: str = "acme", settings: SourceSettings | None = None
) -> Source:
    return Source(
        id=1,
        kind=kind,
        slug=slug,
        settings=settings or SourceSettings(),
        crawl_interval=timedelta(hours=6),
        enabled=True,
        schedule=CrawlSchedule(NOW),
    )


def http_client(
    handler: Callable[[httpx.Request], httpx.Response],
    guard: UrlGuard | None = None,
    limits: FetchLimits | None = None,
) -> HttpClient:
    client = httpx.AsyncClient(transport=mock_transport(handler))
    return HttpClient(client, HostThrottle(0.0), guard or UrlGuard(PublicResolver()), limits)


def listing_of[E](result: Result[Listing, E]) -> Listing:
    assert result, result
    return result.value


def seeded_adapter(
    handler: Callable[[httpx.Request], httpx.Response], kind: SourceKind
) -> SourceAdapter:
    adapter = RegistryAdapterFactory(http_client(handler)).build(
        kind, SEEDED_SETTINGS.get(kind.value, {})
    )
    assert adapter is not None
    return adapter


def seeded_settings(kind: SourceKind) -> Any:
    return BLUEPRINTS[kind].settings_type(**SEEDED_SETTINGS.get(kind.value, {}))


def _load_seeded_settings() -> dict[str, dict[str, str | int]]:
    path = Path(__file__).parents[3] / "alembic/versions/0004_seed_adapter_settings.py"
    spec = importlib.util.spec_from_file_location("seed_adapter_settings", path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    defaults: dict[str, dict[str, str | int]] = module.DEFAULTS
    return defaults


SEEDED_SETTINGS = _load_seeded_settings()
