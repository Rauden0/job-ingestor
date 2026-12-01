import asyncio
from collections.abc import Iterator

import pytest
from alembic.autogenerate import compare_metadata
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import Connection, inspect, text
from sqlalchemy.ext.asyncio import create_async_engine

from job_ingestor.entrypoints.migrate import migrate as run_upgrade
from job_ingestor.infrastructure.db.tables import metadata
from tests.infrastructure import alembic_config, create_database, downgrade, migrate

APP_TABLES = {"source", "posting_fingerprint", "adapter_setting", "host_slot"}


@pytest.fixture
def scratch_database(postgres_server: str) -> Iterator[str]:
    yield create_database(postgres_server, "ingestor_migrations")


async def tables(url: str) -> set[str]:
    engine = create_async_engine(url)
    async with engine.connect() as connection:
        names = await connection.run_sync(lambda c: set(inspect(c).get_table_names()))
    await engine.dispose()
    return names - {"alembic_version"}


async def seeded_settings(url: str) -> int:
    engine = create_async_engine(url)
    async with engine.connect() as connection:
        count = await connection.scalar(text("SELECT count(*) FROM adapter_setting"))
    await engine.dispose()
    return int(count or 0)


async def test_upgrade_downgrade_and_upgrade_again(scratch_database: str) -> None:
    await asyncio.to_thread(migrate, scratch_database)
    assert await tables(scratch_database) == APP_TABLES
    assert await seeded_settings(scratch_database) > 0

    await asyncio.to_thread(downgrade, scratch_database)
    assert await tables(scratch_database) == set()

    await asyncio.to_thread(migrate, scratch_database)
    assert await tables(scratch_database) == APP_TABLES


async def test_each_step_down_and_up_again(scratch_database: str) -> None:
    await asyncio.to_thread(migrate, scratch_database)
    for revision in ("0003", "0002", "0001"):
        await asyncio.to_thread(downgrade, scratch_database, revision)
        await asyncio.to_thread(migrate, scratch_database)
    assert await tables(scratch_database) == APP_TABLES


def schema_drift(connection: Connection) -> list[object]:
    return list(compare_metadata(MigrationContext.configure(connection), metadata))


async def test_migrations_match_the_table_definitions(database_url: str) -> None:
    engine = create_async_engine(database_url)
    async with engine.connect() as connection:
        drift = await connection.run_sync(schema_drift)
    await engine.dispose()
    assert drift == []


async def stored_revision(url: str) -> str | None:
    engine = create_async_engine(url)
    async with engine.connect() as connection:
        revision = await connection.scalar(text("SELECT version_num FROM alembic_version"))
    await engine.dispose()
    return None if revision is None else str(revision)


async def stamp(url: str, revision: str) -> None:
    engine = create_async_engine(url)
    async with engine.begin() as connection:
        await connection.execute(
            text("UPDATE alembic_version SET version_num = :revision"), {"revision": revision}
        )
    await engine.dispose()


async def test_migrate_upgrades_a_database_behind_the_image(scratch_database: str) -> None:
    await asyncio.to_thread(migrate, scratch_database, "0005")

    assert await asyncio.to_thread(run_migrate, scratch_database) == 0

    assert await stored_revision(scratch_database) == head_revision()


async def test_migrate_leaves_a_database_a_newer_release_migrated(scratch_database: str) -> None:
    """A rollback deploys an older image on the newer schema; `alembic upgrade head` failed
    there, as the older image does not know the newer revision."""
    await asyncio.to_thread(migrate, scratch_database)
    await stamp(scratch_database, "0999")

    assert await asyncio.to_thread(run_migrate, scratch_database) == 0

    assert await stored_revision(scratch_database) == "0999"
    assert await tables(scratch_database) == APP_TABLES


def run_migrate(url: str) -> int:
    return run_upgrade(alembic_config(url), url)


def head_revision() -> str:
    [head] = ScriptDirectory.from_config(
        alembic_config("postgresql+asyncpg://unused/db")
    ).get_heads()
    return head
