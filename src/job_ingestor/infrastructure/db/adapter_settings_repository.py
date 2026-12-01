from sqlalchemy import func, select
from sqlalchemy.dialects.postgresql import Insert, insert
from sqlalchemy.ext.asyncio import AsyncEngine

from job_ingestor.domain.adapter_settings import SettingValues
from job_ingestor.domain.errors import StorageFailed
from job_ingestor.domain.result import Ok, Result, attempt
from job_ingestor.infrastructure.db.errors import DB_ERRORS, storage_failed
from job_ingestor.infrastructure.db.tables import adapter_setting_table


class AdapterSettingsRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def load_all(self) -> Result[dict[str, dict[str, object]], StorageFailed]:
        table = adapter_setting_table
        statement = select(table.c.kind, table.c.name, table.c.value)

        async def run() -> dict[str, dict[str, object]]:
            async with self._engine.connect() as connection:
                rows = await connection.execute(statement)
                settings: dict[str, dict[str, object]] = {}
                for kind, name, value in rows.all():
                    settings.setdefault(kind, {})[name] = value
                return settings

        return await attempt(run, storage_failed, DB_ERRORS)

    async def load(self, kind: str) -> Result[dict[str, object], StorageFailed]:
        table = adapter_setting_table
        statement = select(table.c.name, table.c.value).where(table.c.kind == kind)

        async def run() -> dict[str, object]:
            async with self._engine.connect() as connection:
                rows = await connection.execute(statement)
                return {name: value for name, value in rows.all()}

        return await attempt(run, storage_failed, DB_ERRORS)

    async def save(self, kind: str, updates: SettingValues) -> Result[None, StorageFailed]:
        if not updates:
            return Ok(None)

        async def run() -> None:
            async with self._engine.begin() as connection:
                await connection.execute(_upsert(kind, updates))

        return await attempt(run, storage_failed, DB_ERRORS)


def _upsert(kind: str, updates: SettingValues) -> Insert:
    statement = insert(adapter_setting_table).values(
        [{"kind": kind, "name": name, "value": value} for name, value in updates.items()]
    )
    return statement.on_conflict_do_update(
        index_elements=["kind", "name"],
        set_={"value": statement.excluded.value, "updated_at": func.now()},
    )
