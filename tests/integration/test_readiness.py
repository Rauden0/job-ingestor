from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from job_ingestor.domain.errors import StorageFailed
from job_ingestor.domain.result import Err
from job_ingestor.infrastructure.db.readiness import DatabaseReadiness


async def test_live_database_is_ready(engine: AsyncEngine) -> None:
    assert await DatabaseReadiness(engine).check()


async def test_unreachable_database_is_not_ready(engine: AsyncEngine) -> None:
    unreachable = create_async_engine(engine.url.set(port=1), connect_args={"timeout": 2})
    result = await DatabaseReadiness(unreachable).check()
    await unreachable.dispose()
    assert isinstance(result, Err) and isinstance(result.error, StorageFailed)
