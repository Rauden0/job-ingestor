from dataclasses import dataclass, field

from job_ingestor.application.adapter_settings import (
    AdapterCatalog,
    AdapterResolver,
    GetAdapterSettings,
    ListAdapterSettings,
    UpdateAdapterSettings,
)
from job_ingestor.application.ports import SourceAdapter
from job_ingestor.domain.adapter_settings import CountSetting, SettingValues, TemplateSetting
from job_ingestor.domain.errors import AdapterNotAvailable, InvalidAdapterSetting, StorageFailed
from job_ingestor.domain.posting import Listing
from job_ingestor.domain.result import Err, Ok
from job_ingestor.domain.source import SourceKind
from tests.unit.fakes import InMemoryAdapterSettingsRepository, StubAdapter

CATALOG = AdapterCatalog(
    {
        SourceKind.BREEZY: (TemplateSetting("api_url", frozenset({"slug"})),),
        SourceKind.WORKDAY: (CountSetting("page_size"), CountSetting("default_max_pages")),
    }
)
BREEZY = {"api_url": "https://{slug}.breezy.hr/json"}


@dataclass
class RecordingFactory:
    built: list[tuple[SourceKind, SettingValues]] = field(default_factory=list)

    def build(self, kind: SourceKind, settings: SettingValues) -> SourceAdapter | None:
        self.built.append((kind, settings))
        return StubAdapter(Ok(Listing((), complete=True)))


def use_cases(
    repository: InMemoryAdapterSettingsRepository,
) -> tuple[ListAdapterSettings, GetAdapterSettings, UpdateAdapterSettings]:
    get = GetAdapterSettings(repository, CATALOG)
    update = UpdateAdapterSettings(repository, CATALOG, get)
    return ListAdapterSettings(repository, CATALOG), get, update


async def test_resolver_builds_adapter_from_stored_settings() -> None:
    factory = RecordingFactory()
    repository = InMemoryAdapterSettingsRepository({"breezy": dict(BREEZY)})

    adapter = await AdapterResolver(repository, CATALOG, factory).get(SourceKind.BREEZY)

    assert adapter
    assert factory.built == [(SourceKind.BREEZY, BREEZY)]


async def test_resolver_picks_up_changes_on_next_lookup() -> None:
    factory = RecordingFactory()
    repository = InMemoryAdapterSettingsRepository({"breezy": dict(BREEZY)})
    resolver = AdapterResolver(repository, CATALOG, factory)

    await resolver.get(SourceKind.BREEZY)
    await repository.save("breezy", {"api_url": "https://{slug}.mirror.example/json"})
    await resolver.get(SourceKind.BREEZY)

    assert factory.built[-1] == (
        SourceKind.BREEZY,
        {"api_url": "https://{slug}.mirror.example/json"},
    )


async def test_resolver_refuses_adapter_with_missing_settings() -> None:
    factory = RecordingFactory()
    resolver = AdapterResolver(InMemoryAdapterSettingsRepository(), CATALOG, factory)

    result = await resolver.get(SourceKind.BREEZY)

    assert result == Err(InvalidAdapterSetting(SourceKind.BREEZY, "api_url", "missing"))
    assert factory.built == []


async def test_resolver_refuses_adapter_with_invalid_stored_settings() -> None:
    repository = InMemoryAdapterSettingsRepository({"workday": {"page_size": 0}})
    resolver = AdapterResolver(repository, CATALOG, RecordingFactory())

    result = await resolver.get(SourceKind.WORKDAY)

    assert isinstance(result, Err) and isinstance(result.error, InvalidAdapterSetting)


async def test_resolver_reports_unknown_kind() -> None:
    resolver = AdapterResolver(InMemoryAdapterSettingsRepository(), CATALOG, RecordingFactory())
    assert await resolver.get(SourceKind.LEVER) == Err(AdapterNotAvailable(SourceKind.LEVER))


async def test_list_reports_which_adapters_are_usable() -> None:
    repository = InMemoryAdapterSettingsRepository({"breezy": dict(BREEZY)})
    list_settings, _, _ = use_cases(repository)

    views = (await list_settings.execute()).unwrap()

    assert {view.kind: view.usable for view in views} == {
        SourceKind.BREEZY: True,
        SourceKind.WORKDAY: False,
    }


async def test_update_saves_partial_changes() -> None:
    repository = InMemoryAdapterSettingsRepository()
    _, _, update = use_cases(repository)

    first = (await update.execute(SourceKind.WORKDAY, {"page_size": 40})).unwrap()
    second = (await update.execute(SourceKind.WORKDAY, {"default_max_pages": 3})).unwrap()

    assert not first.usable
    assert second.usable
    assert repository.stored == {"workday": {"page_size": 40, "default_max_pages": 3}}


async def test_update_rejects_invalid_value_without_saving() -> None:
    repository = InMemoryAdapterSettingsRepository()
    _, _, update = use_cases(repository)

    result = await update.execute(SourceKind.BREEZY, {"api_url": "https://{tenant}.x"})

    assert isinstance(result, Err) and isinstance(result.error, InvalidAdapterSetting)
    assert repository.stored == {}


async def test_update_unknown_kind_returns_not_available() -> None:
    _, _, update = use_cases(InMemoryAdapterSettingsRepository())
    result = await update.execute(SourceKind.LEVER, {"api_url": "https://x"})
    assert result == Err(AdapterNotAvailable(SourceKind.LEVER))


async def test_list_propagates_storage_failure() -> None:
    repository = InMemoryAdapterSettingsRepository(fail_with=StorageFailed("db down"))
    list_settings, _, _ = use_cases(repository)
    assert await list_settings.execute() == Err(StorageFailed("db down"))
