from collections.abc import Mapping
from dataclasses import dataclass

from job_ingestor.application.ports import (
    AdapterError,
    AdapterFactory,
    AdapterSettingsRepository,
    SourceAdapter,
)
from job_ingestor.domain.adapter_settings import SettingSpec, validate_settings, validate_values
from job_ingestor.domain.errors import AdapterNotAvailable, InvalidAdapterSetting, StorageFailed
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import SourceKind
from job_ingestor.log import get_logger

log = get_logger(__name__)

type GetAdapterSettingsError = AdapterNotAvailable | StorageFailed
type UpdateAdapterSettingsError = AdapterNotAvailable | InvalidAdapterSetting | StorageFailed


@dataclass(frozen=True, slots=True)
class AdapterCatalog:
    specs: Mapping[SourceKind, tuple[SettingSpec, ...]]

    def specs_for(self, kind: SourceKind) -> Result[tuple[SettingSpec, ...], AdapterNotAvailable]:
        specs = self.specs.get(kind)
        return Err(AdapterNotAvailable(kind)) if specs is None else Ok(specs)


@dataclass(frozen=True, slots=True)
class AdapterSettingsView:
    kind: SourceKind
    specs: tuple[SettingSpec, ...]
    settings: Mapping[str, object]
    problem: InvalidAdapterSetting | None

    @property
    def usable(self) -> bool:
        return self.problem is None


class AdapterResolver:
    def __init__(
        self,
        repository: AdapterSettingsRepository,
        catalog: AdapterCatalog,
        factory: AdapterFactory,
    ) -> None:
        self._repository = repository
        self._catalog = catalog
        self._factory = factory

    async def get(self, kind: SourceKind) -> Result[SourceAdapter, AdapterError]:
        specs = self._catalog.specs_for(kind)
        if not specs:
            return specs
        stored = await self._repository.load(kind)
        if not stored:
            return stored
        settings = validate_settings(kind, specs.value, stored.value)
        if not settings:
            log.error("adapter %s is not usable: %s", kind, settings.error.message)
            return settings
        adapter = self._factory.build(kind, settings.value)
        if adapter is None:
            return Err(AdapterNotAvailable(kind))
        return Ok(adapter)


class ListAdapterSettings:
    def __init__(self, repository: AdapterSettingsRepository, catalog: AdapterCatalog) -> None:
        self._repository = repository
        self._catalog = catalog

    async def execute(self) -> Result[tuple[AdapterSettingsView, ...], StorageFailed]:
        stored = await self._repository.load_all()
        if not stored:
            return stored
        return Ok(
            tuple(
                adapter_view(kind, specs, stored.value.get(kind, {}))
                for kind, specs in self._catalog.specs.items()
            )
        )


class GetAdapterSettings:
    def __init__(self, repository: AdapterSettingsRepository, catalog: AdapterCatalog) -> None:
        self._repository = repository
        self._catalog = catalog

    async def execute(
        self, kind: SourceKind
    ) -> Result[AdapterSettingsView, GetAdapterSettingsError]:
        specs = self._catalog.specs_for(kind)
        if not specs:
            return specs
        stored = await self._repository.load(kind)
        if not stored:
            return stored
        return Ok(adapter_view(kind, specs.value, stored.value))


class UpdateAdapterSettings:
    def __init__(
        self,
        repository: AdapterSettingsRepository,
        catalog: AdapterCatalog,
        get_adapter_settings: GetAdapterSettings,
    ) -> None:
        self._repository = repository
        self._catalog = catalog
        self._get_adapter_settings = get_adapter_settings

    async def execute(
        self, kind: SourceKind, changes: Mapping[str, object]
    ) -> Result[AdapterSettingsView, UpdateAdapterSettingsError]:
        specs = self._catalog.specs_for(kind)
        if not specs:
            return specs
        valid = validate_values(kind, specs.value, changes)
        if not valid:
            return valid
        saved = await self._repository.save(kind, valid.value)
        if not saved:
            return saved
        log.info("adapter %s settings changed: %s", kind, valid.value)
        return await self._get_adapter_settings.execute(kind)


def adapter_view(
    kind: SourceKind, specs: tuple[SettingSpec, ...], stored: Mapping[str, object]
) -> AdapterSettingsView:
    checked = validate_settings(kind, specs, stored)
    problem = None if checked else checked.error
    return AdapterSettingsView(kind, specs, stored, problem)
