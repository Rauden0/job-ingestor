from collections.abc import AsyncIterator

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from job_ingestor.domain.adapter_settings import validate_settings
from job_ingestor.domain.source import SourceKind
from job_ingestor.infrastructure.adapters.registry import adapter_catalog
from job_ingestor.infrastructure.db.adapter_settings_repository import AdapterSettingsRepository
from tests.unit.adapters.support import SEEDED_SETTINGS

TEST_KIND = "it-kind"


@pytest.fixture
async def repository(engine: AsyncEngine) -> AsyncIterator[AdapterSettingsRepository]:
    yield AdapterSettingsRepository(engine)
    async with engine.begin() as connection:
        await connection.execute(
            text("DELETE FROM adapter_setting WHERE kind = :kind"), {"kind": TEST_KIND}
        )


async def test_migrations_seed_every_adapter(repository: AdapterSettingsRepository) -> None:
    stored = (await repository.load_all()).unwrap()
    assert stored == SEEDED_SETTINGS
    assert set(stored) | {"rss", "jsonld"} == {kind.value for kind in SourceKind}


async def test_load_reads_one_kind(repository: AdapterSettingsRepository) -> None:
    stored = (await repository.load(SourceKind.GREENHOUSE)).unwrap()
    assert stored == {"api_url": "https://boards-api.greenhouse.io/v1/boards/{slug}/jobs"}


async def test_save_inserts_then_updates(repository: AdapterSettingsRepository) -> None:
    await repository.save(TEST_KIND, {"api_url": "https://a/{slug}", "page_size": 10})
    await repository.save(TEST_KIND, {"page_size": 20})

    assert (await repository.load(TEST_KIND)).unwrap() == {
        "api_url": "https://a/{slug}",
        "page_size": 20,
    }


async def test_save_without_changes_is_a_no_op(repository: AdapterSettingsRepository) -> None:
    assert await repository.save(TEST_KIND, {})
    assert (await repository.load(TEST_KIND)).unwrap() == {}


async def test_seeded_settings_validate_against_the_catalog(
    repository: AdapterSettingsRepository,
) -> None:
    stored = (await repository.load_all()).unwrap()
    for kind, specs in adapter_catalog().specs.items():
        assert validate_settings(kind, specs, stored.get(kind.value, {}))
