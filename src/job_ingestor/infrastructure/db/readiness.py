from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from job_ingestor.domain.errors import StorageFailed
from job_ingestor.domain.result import Result, attempt
from job_ingestor.infrastructure.db.errors import DB_ERRORS, storage_failed


class DatabaseReadiness:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def check(self) -> Result[None, StorageFailed]:
        async def run() -> None:
            async with self._engine.connect() as connection:
                await connection.execute(text("SELECT 1"))

        return await attempt(run, storage_failed, DB_ERRORS)
