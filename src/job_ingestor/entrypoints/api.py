from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from dishka import AsyncContainer
from dishka.integrations.fastapi import DishkaRoute, FromDishka, setup_dishka
from fastapi import APIRouter, Depends, FastAPI
from fastapi.middleware.gzip import GZipMiddleware

from job_ingestor.application.adapter_settings import (
    GetAdapterSettings,
    ListAdapterSettings,
    UpdateAdapterSettings,
)
from job_ingestor.application.ports import Clock, Readiness
from job_ingestor.application.sources import (
    DiscoverSources,
    GetSource,
    ListSources,
    RegisterSource,
    ScheduleCrawlNow,
    SetSourceEnabled,
    SummarizeHealth,
)
from job_ingestor.domain.health import SourceHealth
from job_ingestor.domain.source import SourceKind
from job_ingestor.entrypoints.admin import admin_only
from job_ingestor.entrypoints.http_errors import http_error
from job_ingestor.entrypoints.schemas import (
    AdapterSettingsOut,
    DiscoverIn,
    DiscoverOut,
    SourceIn,
    SourceOut,
)
from job_ingestor.infrastructure.container import build_container
from job_ingestor.infrastructure.settings import Settings

ADMIN = [Depends(admin_only)]

router = APIRouter(prefix="/sources", tags=["sources"], route_class=DishkaRoute)
adapter_router = APIRouter(prefix="/adapters", tags=["adapters"], route_class=DishkaRoute)
health_router = APIRouter(tags=["health"], route_class=DishkaRoute)


@health_router.get("/healthz")
async def healthz() -> dict[str, str]:
    return {"status": "ok"}


@health_router.get("/readyz")
async def readyz(readiness: FromDishka[Readiness]) -> dict[str, str]:
    ready = await readiness.check()
    if not ready:
        raise http_error(ready.error)
    return {"status": "ready"}


@router.post("", status_code=201, dependencies=ADMIN)
async def register_source(
    body: SourceIn, register_source: FromDishka[RegisterSource], clock: FromDishka[Clock]
) -> SourceOut:
    result = await register_source.execute(body.to_domain())
    if not result:
        raise http_error(result.error)
    return SourceOut.from_domain(result.value, clock.now())


@router.get("")
async def list_sources(
    list_sources: FromDishka[ListSources],
    clock: FromDishka[Clock],
    health: SourceHealth | None = None,
) -> list[SourceOut]:
    result = await list_sources.execute(health)
    if not result:
        raise http_error(result.error)
    return [SourceOut.from_domain(source, clock.now()) for source in result.value]


@router.get("/health")
async def health_summary(summarize_health: FromDishka[SummarizeHealth]) -> dict[SourceHealth, int]:
    result = await summarize_health.execute()
    if not result:
        raise http_error(result.error)
    return result.value


@router.get("/{source_id}")
async def get_source(
    source_id: int, get_source: FromDishka[GetSource], clock: FromDishka[Clock]
) -> SourceOut:
    result = await get_source.execute(source_id)
    if not result:
        raise http_error(result.error)
    return SourceOut.from_domain(result.value, clock.now())


@router.post("/{source_id}/enable", dependencies=ADMIN)
async def enable_source(
    source_id: int, set_source_enabled: FromDishka[SetSourceEnabled], clock: FromDishka[Clock]
) -> SourceOut:
    result = await set_source_enabled.execute(source_id, enabled=True)
    if not result:
        raise http_error(result.error)
    return SourceOut.from_domain(result.value, clock.now())


@router.post("/{source_id}/disable", dependencies=ADMIN)
async def disable_source(
    source_id: int, set_source_enabled: FromDishka[SetSourceEnabled], clock: FromDishka[Clock]
) -> SourceOut:
    result = await set_source_enabled.execute(source_id, enabled=False)
    if not result:
        raise http_error(result.error)
    return SourceOut.from_domain(result.value, clock.now())


@router.post("/{source_id}/crawl", status_code=202, dependencies=ADMIN)
async def crawl_now(
    source_id: int, schedule_crawl_now: FromDishka[ScheduleCrawlNow], clock: FromDishka[Clock]
) -> SourceOut:
    result = await schedule_crawl_now.execute(source_id)
    if not result:
        raise http_error(result.error)
    return SourceOut.from_domain(result.value, clock.now())


@router.post("/discover", dependencies=ADMIN)
async def discover_sources(
    body: DiscoverIn, discover_sources: FromDishka[DiscoverSources], clock: FromDishka[Clock]
) -> DiscoverOut:
    result = await discover_sources.execute(str(body.url))
    if not result:
        raise http_error(result.error)
    return DiscoverOut(
        registered=[
            SourceOut.from_domain(source, clock.now()) for source in result.value.registered
        ],
        skipped=[error.message for error in result.value.skipped],
    )


@adapter_router.get("")
async def list_adapter_settings(
    list_adapter_settings: FromDishka[ListAdapterSettings],
) -> list[AdapterSettingsOut]:
    result = await list_adapter_settings.execute()
    if not result:
        raise http_error(result.error)
    return [AdapterSettingsOut.from_domain(view) for view in result.value]


@adapter_router.get("/{kind}")
async def get_adapter_settings(
    kind: SourceKind, get_adapter_settings: FromDishka[GetAdapterSettings]
) -> AdapterSettingsOut:
    result = await get_adapter_settings.execute(kind)
    if not result:
        raise http_error(result.error)
    return AdapterSettingsOut.from_domain(result.value)


@adapter_router.patch("/{kind}", dependencies=ADMIN)
async def update_adapter_settings(
    kind: SourceKind,
    changes: dict[str, str | int],
    update_adapter_settings: FromDishka[UpdateAdapterSettings],
) -> AdapterSettingsOut:
    result = await update_adapter_settings.execute(kind, changes)
    if not result:
        raise http_error(result.error)
    return AdapterSettingsOut.from_domain(result.value)


def create_app(
    container: AsyncContainer | None = None, settings: Settings | None = None
) -> FastAPI:
    settings = settings or Settings()
    container = container or build_container(settings)

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        problem = (await container.get(Settings)).admin_key_problem()
        if problem is not None:
            await container.close()
            raise RuntimeError(f"refusing to start the API: {problem}")
        yield
        await container.close()

    app = FastAPI(title="job-ingestor", version="0.1.0", lifespan=lifespan)
    app.add_middleware(GZipMiddleware, minimum_size=settings.gzip_from_bytes)
    app.include_router(router)
    app.include_router(adapter_router)
    app.include_router(health_router)

    setup_dishka(container, app)
    return app
