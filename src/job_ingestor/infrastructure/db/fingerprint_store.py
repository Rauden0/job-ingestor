from sqlalchemy import Delete, Text, all_, any_, bindparam, delete, func, select
from sqlalchemy.dialects.postgresql import ARRAY, Insert, insert
from sqlalchemy.ext.asyncio import AsyncEngine

from job_ingestor.domain.errors import StorageFailed
from job_ingestor.domain.posting import Posting, PostingRef, fingerprint
from job_ingestor.domain.result import Ok, Result, attempt
from job_ingestor.infrastructure.db.errors import DB_ERRORS, storage_failed
from job_ingestor.infrastructure.db.tables import fingerprint_table, source_table

# Three bind parameters per row; Postgres allows 32767 per statement.
UPSERT_BATCH = 1000


class FingerprintStore:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def known(self, source_id: int) -> Result[dict[str, str], StorageFailed]:
        statement = select(fingerprint_table.c.external_id, fingerprint_table.c.fingerprint).where(
            fingerprint_table.c.source_id == source_id
        )

        async def run() -> dict[str, str]:
            async with self._engine.connect() as connection:
                rows = await connection.execute(statement)
                return {external_id: value for external_id, value in rows.all()}

        return await attempt(run, storage_failed, DB_ERRORS)

    async def remember(
        self, source_id: int, postings: tuple[Posting, ...]
    ) -> Result[None, StorageFailed]:
        if not postings:
            return Ok(None)
        values = [
            {"source_id": source_id, "external_id": p.external_id, "fingerprint": fingerprint(p)}
            for p in postings
        ]

        async def run() -> None:
            async with self._engine.begin() as connection:
                for start in range(0, len(values), UPSERT_BATCH):
                    await connection.execute(_upsert(values[start : start + UPSERT_BATCH]))

        return await attempt(run, storage_failed, DB_ERRORS)

    async def forget_missing(
        self, source_id: int, listed: tuple[str, ...]
    ) -> Result[None, StorageFailed]:
        table = fingerprint_table
        # one array parameter, however long the listing: IN (...) would hit the bind limit
        statement = delete(table).where(
            table.c.source_id == source_id,
            table.c.external_id != all_(bindparam("listed", list(listed), type_=ARRAY(Text))),
        )

        return await self._delete(statement)

    async def forget(
        self, source_id: int, external_ids: tuple[str, ...]
    ) -> Result[None, StorageFailed]:
        if not external_ids:
            return Ok(None)
        table = fingerprint_table
        statement = delete(table).where(
            table.c.source_id == source_id,
            table.c.external_id == any_(bindparam("ids", list(external_ids), type_=ARRAY(Text))),
        )
        return await self._delete(statement)

    async def forget_undelivered(self, posting: PostingRef) -> Result[None, StorageFailed]:
        # Source.key: the source_key setting, or the slug when it is unset or empty.
        key = func.coalesce(
            func.nullif(source_table.c.settings.op("->>")("source_key"), ""), source_table.c.slug
        )
        sources = select(source_table.c.id).where(
            source_table.c.kind == posting.kind.value, key == posting.source_key
        )
        statement = delete(fingerprint_table).where(
            fingerprint_table.c.external_id == posting.external_id,
            fingerprint_table.c.source_id.in_(sources),
        )
        return await self._delete(statement)

    async def _delete(self, statement: Delete) -> Result[None, StorageFailed]:
        async def run() -> None:
            async with self._engine.begin() as connection:
                await connection.execute(statement)

        return await attempt(run, storage_failed, DB_ERRORS)


def _upsert(values: list[dict[str, object]]) -> Insert:
    statement = insert(fingerprint_table).values(values)
    return statement.on_conflict_do_update(
        index_elements=["source_id", "external_id"],
        set_={"fingerprint": statement.excluded.fingerprint, "last_seen_at": func.now()},
    )
