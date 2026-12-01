from datetime import timedelta

from sqlalchemy import DateTime, Interval, func, literal
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy.sql.dml import ReturningInsert

from job_ingestor.domain.errors import StorageFailed
from job_ingestor.domain.result import Result, attempt
from job_ingestor.infrastructure.db.errors import DB_ERRORS, storage_failed
from job_ingestor.infrastructure.db.tables import host_slot_table


class DatabaseHostPacer:
    """Hands out request slots of a host to every process that uses the database."""

    def __init__(self, engine: AsyncEngine) -> None:
        self._engine = engine

    async def reserve(self, host: str, interval_s: float) -> Result[float, StorageFailed]:
        """Reserves the next slot of `host` and returns the seconds until it starts."""
        statement = reservation(host, timedelta(seconds=interval_s))

        async def run() -> float:
            async with self._engine.begin() as connection:
                until_next = await connection.scalar(statement)
            return max(0.0, float(until_next or 0) - interval_s)

        return await attempt(run, storage_failed, DB_ERRORS)


def reservation(host: str, interval: timedelta) -> ReturningInsert[int]:
    """One statement, so the row lock orders concurrent reservations. The database's clock
    times the slots: those of the processes may differ. Returns the seconds from now to the
    end of the reserved slot."""
    slot = host_slot_table
    moment = DateTime(timezone=True)
    now = func.clock_timestamp(type_=moment)
    step = literal(interval, Interval())
    free_at = func.greatest(slot.c.next_request_at, now, type_=moment)
    return (
        insert(slot)
        .values(host=host, next_request_at=now + step)
        .on_conflict_do_update(
            index_elements=[slot.c.host], set_={"next_request_at": free_at + step}
        )
        .returning(func.extract("epoch", slot.c.next_request_at - now))
    )
