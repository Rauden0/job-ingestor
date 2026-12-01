from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import timedelta

import httpx
import pytest
from dishka import Provider, Scope, make_async_container, provide
from pydantic import SecretStr

from job_ingestor.application.ports import (
    Adapters,
    AdapterSettingsRepository,
    Clock,
    EventPublisher,
    FingerprintStore,
    PageFetcher,
    Readiness,
    SourceRepository,
)
from job_ingestor.domain.errors import StorageFailed
from job_ingestor.domain.result import Ok
from job_ingestor.domain.source import SourceKind
from job_ingestor.entrypoints.api import create_app
from job_ingestor.infrastructure.container import UseCaseProvider
from job_ingestor.infrastructure.settings import Settings
from tests.unit.fakes import (
    FixedAdapters,
    FixedClock,
    FixedReadiness,
    InMemoryAdapterSettingsRepository,
    InMemoryFingerprintStore,
    InMemorySourceRepository,
    RecordingPublisher,
    StubPageFetcher,
)

CAREERS = "https://acme.com/careers"


class FakeProvider(Provider):
    scope = Scope.APP

    def __init__(
        self, repository: InMemorySourceRepository, settings: Settings | None = None
    ) -> None:
        super().__init__()
        self.repository = repository
        self.app_settings = settings or Settings(admin_auth_disabled=True)
        self.adapter_settings_repository = InMemoryAdapterSettingsRepository()
        self.readiness_probe = FixedReadiness()

    @provide
    def sources(self) -> SourceRepository:
        return self.repository

    @provide
    def clock(self) -> Clock:
        return FixedClock()

    @provide
    def fingerprints(self) -> FingerprintStore:
        return InMemoryFingerprintStore()

    @provide
    def publisher(self) -> EventPublisher:
        return RecordingPublisher()

    @provide
    def adapters(self) -> Adapters:
        return FixedAdapters()

    @provide
    def page_fetcher(self) -> PageFetcher:
        return StubPageFetcher({f"{CAREERS}": Ok('<a href="https://jobs.lever.co/acme"></a>')})

    @provide
    def adapter_settings(self) -> AdapterSettingsRepository:
        return self.adapter_settings_repository

    @provide
    def settings(self) -> Settings:
        return self.app_settings

    @provide
    def readiness(self) -> Readiness:
        return self.readiness_probe


@asynccontextmanager
async def api_client(
    settings: Settings | None = None,
    readiness: FixedReadiness | None = None,
    repository: InMemorySourceRepository | None = None,
) -> AsyncIterator[httpx.AsyncClient]:
    provider = FakeProvider(repository or InMemorySourceRepository(), settings)
    provider.readiness_probe = readiness or FixedReadiness()
    container = make_async_container(provider, UseCaseProvider())
    app = create_app(container)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as http:
        yield http
    await container.close()


@pytest.fixture
async def client() -> AsyncIterator[httpx.AsyncClient]:
    async with api_client() as http:
        yield http


async def test_register_and_list_sources(client: httpx.AsyncClient) -> None:
    created = await client.post("/sources", json={"kind": "greenhouse", "slug": "jamf"})
    assert created.status_code == 201
    assert created.json()["key"] == "jamf"

    listed = await client.get("/sources")
    assert [s["slug"] for s in listed.json()] == ["jamf"]


async def test_register_duplicate_returns_conflict(client: httpx.AsyncClient) -> None:
    await client.post("/sources", json={"kind": "lever", "slug": "acme"})
    duplicate = await client.post("/sources", json={"kind": "lever", "slug": "acme"})
    assert duplicate.status_code == 409
    assert duplicate.json()["detail"]["error"] == "SourceAlreadyRegistered"


async def test_register_invalid_settings_returns_422_with_field(client: httpx.AsyncClient) -> None:
    response = await client.post("/sources", json={"kind": "workday", "slug": "nxp"})
    assert response.status_code == 422
    assert response.json()["detail"]["field"] == "host"


@pytest.mark.parametrize("interval_s", [10**12, 10**15])
async def test_huge_crawl_interval_is_rejected_not_a_crash(
    client: httpx.AsyncClient, interval_s: int
) -> None:
    body = {"kind": "lever", "slug": "acme", "crawl_interval_s": interval_s}
    assert (await client.post("/sources", json=body)).status_code == 422


async def test_missing_source_returns_404(client: httpx.AsyncClient) -> None:
    assert (await client.get("/sources/42")).status_code == 404


async def test_disable_and_crawl_now(client: httpx.AsyncClient) -> None:
    source_id = (await client.post("/sources", json={"kind": "ashby", "slug": "kiwi"})).json()["id"]
    disabled = await client.post(f"/sources/{source_id}/disable")
    assert disabled.json()["enabled"] is False
    assert (await client.post(f"/sources/{source_id}/crawl")).status_code == 202


async def test_crawl_now_while_a_crawl_is_leased_out_is_a_conflict() -> None:
    repository = InMemorySourceRepository()
    async with api_client(repository=repository) as client:
        source_id = (await client.post("/sources", json={"kind": "ashby", "slug": "kiwi"})).json()[
            "id"
        ]
        (await repository.lease_due(FixedClock().now(), timedelta(minutes=15), 10)).unwrap()
        response = await client.post(f"/sources/{source_id}/crawl")
        listed = (await client.get(f"/sources/{source_id}")).json()
    assert response.status_code == 409
    assert response.json()["detail"]["error"] == "CrawlInProgress"
    assert listed["leased_until"] is not None


async def test_discover_registers_detected_boards(client: httpx.AsyncClient) -> None:
    response = await client.post("/sources/discover", json={"url": CAREERS})
    assert response.status_code == 200
    assert [s["kind"] for s in response.json()["registered"]] == ["lever"]


async def test_new_source_is_pending_and_filterable_by_health(client: httpx.AsyncClient) -> None:
    created = await client.post("/sources", json={"kind": "lever", "slug": "acme"})
    await client.post("/sources", json={"kind": "lever", "slug": "beta"})
    await client.post(f"/sources/{created.json()['id']}/disable")

    pending = await client.get("/sources", params={"health": "pending"})
    assert [s["slug"] for s in pending.json()] == ["beta"]
    assert pending.json()[0]["health"] == "pending"


async def test_health_summary_counts_sources(client: httpx.AsyncClient) -> None:
    await client.post("/sources", json={"kind": "lever", "slug": "acme"})
    summary = (await client.get("/sources/health")).json()
    assert summary["pending"] == 1
    assert summary["failing"] == 0


async def test_large_responses_are_gzipped(client: httpx.AsyncClient) -> None:
    for index in range(20):
        await client.post("/sources", json={"kind": "lever", "slug": f"company-{index}"})
    response = await client.get("/sources", headers={"Accept-Encoding": "gzip"})
    assert response.headers["content-encoding"] == "gzip"
    assert len(response.json()) == 20


async def test_adapter_without_settings_is_reported_unusable(client: httpx.AsyncClient) -> None:
    response = await client.get("/adapters/breezy")
    assert response.status_code == 200
    body = response.json()
    assert body["usable"] is False
    assert body["problem"] == "api_url: missing"
    assert body["required"] == [{"name": "api_url", "type": "template", "placeholders": ["slug"]}]


async def test_adapter_settings_list_covers_every_kind(client: httpx.AsyncClient) -> None:
    kinds = {view["kind"] for view in (await client.get("/adapters")).json()}
    assert kinds == {kind.value for kind in SourceKind}


async def test_patch_adapter_settings_makes_adapter_usable(client: httpx.AsyncClient) -> None:
    custom = "https://{slug}.breezy.example/json"
    updated = await client.patch("/adapters/breezy", json={"api_url": custom})
    assert updated.status_code == 200
    assert updated.json()["usable"] is True
    assert updated.json()["settings"] == {"api_url": custom}


async def test_patch_adapter_settings_rejects_unknown_placeholder(
    client: httpx.AsyncClient,
) -> None:
    response = await client.patch("/adapters/breezy", json={"api_url": "https://{tenant}.x/json"})
    assert response.status_code == 422
    assert response.json()["detail"]["error"] == "InvalidAdapterSetting"


async def test_patch_adapter_settings_rejects_null(client: httpx.AsyncClient) -> None:
    response = await client.patch("/adapters/breezy", json={"api_url": None})
    assert response.status_code == 422


async def test_patch_adapter_settings_requires_configured_api_key() -> None:
    async with api_client(Settings(admin_api_key=SecretStr("secret"))) as http:
        change = {"page_size": 50}
        missing = await http.patch("/adapters/workday", json=change)
        wrong = await http.patch("/adapters/workday", json=change, headers={"X-API-Key": "no"})
        right = await http.patch("/adapters/workday", json=change, headers={"X-API-Key": "secret"})
    assert missing.status_code == 401
    assert wrong.status_code == 401
    assert right.status_code == 200


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("/sources", {"kind": "lever", "slug": "acme"}),
        ("/sources/discover", {"url": CAREERS}),
        ("/sources/1/enable", None),
        ("/sources/1/disable", None),
        ("/sources/1/crawl", None),
    ],
)
async def test_mutating_source_routes_require_configured_api_key(
    path: str, body: dict[str, str] | None
) -> None:
    async with api_client(Settings(admin_api_key=SecretStr("secret"))) as http:
        missing = await http.post(path, json=body)
        right = await http.post(path, json=body, headers={"X-API-Key": "secret"})
    assert missing.status_code == 401
    assert right.status_code != 401


@pytest.mark.parametrize("key", [None, "", "   "])
async def test_unset_or_empty_api_key_keeps_changing_routes_closed(key: str | None) -> None:
    secret = None if key is None else SecretStr(key)
    async with api_client(Settings(admin_api_key=secret)) as http:
        response = await http.post("/sources", json={"kind": "lever", "slug": "acme"})
        empty = await http.post("/sources", json={}, headers={"X-API-Key": ""})
    assert response.status_code == 401
    assert empty.status_code == 401


@pytest.mark.parametrize(
    "settings",
    [
        Settings(),
        Settings(admin_api_key=SecretStr("")),
        Settings(admin_api_key=SecretStr("change-me")),
        Settings(admin_api_key=SecretStr("short-but-not-a-placeholder")),
    ],
)
async def test_api_refuses_to_start_without_a_usable_api_key(settings: Settings) -> None:
    container = make_async_container(FakeProvider(InMemorySourceRepository(), settings))
    app = create_app(container)
    with pytest.raises(RuntimeError, match="ADMIN_API_KEY"):
        async with app.router.lifespan_context(app):
            pass


@pytest.mark.parametrize(
    "settings",
    [Settings(admin_auth_disabled=True), Settings(admin_api_key=SecretStr("k" * 32))],
)
async def test_api_starts_with_a_strong_key_or_auth_explicitly_disabled(
    settings: Settings,
) -> None:
    container = make_async_container(FakeProvider(InMemorySourceRepository(), settings))
    app = create_app(container)
    async with app.router.lifespan_context(app):
        pass


async def test_reads_do_not_need_the_api_key() -> None:
    async with api_client(Settings(admin_api_key=SecretStr("secret"))) as http:
        assert (await http.get("/sources")).status_code == 200
        assert (await http.get("/adapters")).status_code == 200


async def test_healthz_answers_without_dependencies(client: httpx.AsyncClient) -> None:
    response = await client.get("/healthz")
    assert response.json() == {"status": "ok"}


async def test_readyz_is_ready_when_database_answers(client: httpx.AsyncClient) -> None:
    response = await client.get("/readyz")
    assert response.status_code == 200
    assert response.json() == {"status": "ready"}


async def test_readyz_is_unavailable_when_database_is_down() -> None:
    async with api_client(readiness=FixedReadiness(StorageFailed("connection refused"))) as http:
        response = await http.get("/readyz")
    assert response.status_code == 503
    assert response.json()["detail"]["error"] == "StorageFailed"


async def test_enable_turns_a_disabled_source_back_on(client: httpx.AsyncClient) -> None:
    source_id = (await client.post("/sources", json={"kind": "ashby", "slug": "kiwi"})).json()["id"]
    await client.post(f"/sources/{source_id}/disable")
    enabled = await client.post(f"/sources/{source_id}/enable")
    assert enabled.json()["enabled"] is True
    assert (await client.get(f"/sources/{source_id}")).json()["health"] == "pending"


async def test_unknown_adapter_kind_is_rejected_by_validation(client: httpx.AsyncClient) -> None:
    assert (await client.get("/adapters/unknown")).status_code == 422


@pytest.mark.parametrize("path", ["/sources", "/sources/health", "/sources/1"])
async def test_storage_failure_answers_503(path: str) -> None:
    broken = InMemorySourceRepository(fail_with=StorageFailed("db down"))
    async with api_client(repository=broken) as http:
        response = await http.get(path)
    assert response.status_code == 503
    assert response.json()["detail"] == {"error": "StorageFailed", "reason": "db down"}
