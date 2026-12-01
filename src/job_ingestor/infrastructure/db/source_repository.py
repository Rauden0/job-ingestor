from datetime import datetime, timedelta
from typing import Any

from sqlalchemy import Executable, or_, select, update
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine

from job_ingestor.domain.errors import (
    CrawlInProgress,
    CrawlSuperseded,
    SourceAlreadyRegistered,
    SourceNotFound,
    StorageFailed,
)
from job_ingestor.domain.result import Err, Ok, Result, attempt
from job_ingestor.domain.source import CrawlSchedule, Source, SourceDraft
from job_ingestor.infrastructure.db.errors import DB_ERRORS, storage_failed
from job_ingestor.infrastructure.db.mapping import (
    row_to_source,
    schedule_to_row,
    settings_to_json,
)
from job_ingestor.infrastructure.db.tables import source_table

type Row = dict[str, Any]


class SourceRepository:
    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def add(
        self, draft: SourceDraft, next_crawl_at: datetime
    ) -> Result[Source, SourceAlreadyRegistered | StorageFailed]:
        statement = (
            insert(source_table)
            .values(
                kind=draft.kind.value,
                slug=draft.slug,
                settings=settings_to_json(draft.settings),
                crawl_interval_s=int(draft.crawl_interval.total_seconds()),
                next_crawl_at=next_crawl_at,
            )
            .on_conflict_do_nothing(index_elements=["kind", "slug"])
            .returning(source_table)
        )
        rows = await self._write(statement)
        if not rows:
            return rows
        if not rows.value:
            return Err(SourceAlreadyRegistered(draft.kind, draft.slug))
        return Ok(row_to_source(rows.value[0]))

    async def get(self, source_id: int) -> Result[Source, SourceNotFound | StorageFailed]:
        rows = await self._read(select(source_table).where(source_table.c.id == source_id))
        return _single(rows, source_id)

    async def list_all(self) -> Result[tuple[Source, ...], StorageFailed]:
        rows = await self._read(select(source_table).order_by(source_table.c.id))
        return _many(rows)

    async def lease_due(
        self, now: datetime, lease: timedelta, limit: int
    ) -> Result[tuple[Source, ...], StorageFailed]:
        due = (
            select(source_table.c.id)
            .where(source_table.c.enabled, source_table.c.next_crawl_at <= now)
            .order_by(source_table.c.next_crawl_at)
            .limit(limit)
            .with_for_update(skip_locked=True)
            .scalar_subquery()
        )
        statement = (
            update(source_table)
            .where(source_table.c.id.in_(due))
            .values(
                next_crawl_at=now + lease,
                leased_until=now + lease,
                lease_token=source_table.c.lease_token + 1,
            )
            .returning(source_table)
        )
        rows = await self._write(statement)
        return _many(rows)

    async def renew_lease(
        self, source_id: int, lease_token: int, now: datetime, lease: timedelta
    ) -> Result[Source, SourceNotFound | CrawlSuperseded | StorageFailed]:
        statement = (
            update(source_table)
            .where(
                source_table.c.id == source_id,
                source_table.c.lease_token == lease_token,
                source_table.c.leased_until.is_not(None),
            )
            .values(next_crawl_at=now + lease, leased_until=now + lease)
            .returning(source_table)
        )
        rows = await self._write(statement)
        if not rows or rows.value:
            return _single(rows, source_id)
        current = await self.get(source_id)
        if not current:
            return current
        return Err(CrawlSuperseded(source_id, lease_token))

    async def save_schedule(
        self, source_id: int, schedule: CrawlSchedule
    ) -> Result[None, StorageFailed]:
        statement = (
            update(source_table)
            .where(source_table.c.id == source_id)
            .values(**schedule_to_row(schedule))
        )
        rows = await self._write(statement, returns_rows=False)
        return rows.map(lambda _: None)

    async def set_enabled(
        self, source_id: int, enabled: bool
    ) -> Result[Source, SourceNotFound | StorageFailed]:
        statement = (
            update(source_table)
            .where(source_table.c.id == source_id)
            .values(enabled=enabled)
            .returning(source_table)
        )
        rows = await self._write(statement)
        return _single(rows, source_id)

    async def request_crawl(
        self, source_id: int, now: datetime
    ) -> Result[Source, SourceNotFound | CrawlInProgress | StorageFailed]:
        not_leased = or_(source_table.c.leased_until.is_(None), source_table.c.leased_until <= now)
        statement = (
            update(source_table)
            .where(source_table.c.id == source_id, not_leased)
            .values(next_crawl_at=now)
            .returning(source_table)
        )
        rows = await self._write(statement)
        if not rows or rows.value:
            return _single(rows, source_id)
        current = await self.get(source_id)
        if not current:
            return current
        leased_until = current.value.schedule.leased_until
        return Err(CrawlInProgress(source_id, leased_until or now))

    async def _read(self, statement: Executable) -> Result[list[Row], StorageFailed]:
        async def run() -> list[Row]:
            async with self._engine.connect() as connection:
                result = await connection.execute(statement)
                return [dict(row) for row in result.mappings().all()]

        return await attempt(run, storage_failed, DB_ERRORS)

    async def _write(
        self, statement: Executable, returns_rows: bool = True
    ) -> Result[list[Row], StorageFailed]:
        async def run() -> list[Row]:
            async with self._engine.begin() as connection:
                result = await connection.execute(statement)
                return [dict(row) for row in result.mappings().all()] if returns_rows else []

        return await attempt(run, storage_failed, DB_ERRORS)


def _single(
    rows: Result[list[Row], StorageFailed], source_id: int
) -> Result[Source, SourceNotFound | StorageFailed]:
    if not rows:
        return rows
    if not rows.value:
        return Err(SourceNotFound(source_id))
    return Ok(row_to_source(rows.value[0]))


def _many(rows: Result[list[Row], StorageFailed]) -> Result[tuple[Source, ...], StorageFailed]:
    if not rows:
        return rows
    return Ok(tuple(row_to_source(row) for row in rows.value))
