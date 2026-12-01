import asyncio

from alembic import context
from sqlalchemy.ext.asyncio import create_async_engine

from job_ingestor.infrastructure.settings import Settings


def database_url() -> str:
    return context.config.get_main_option("sqlalchemy.url") or Settings().database_url


async def run_migrations() -> None:
    engine = create_async_engine(database_url())
    async with engine.begin() as connection:
        await connection.run_sync(_run)
    await engine.dispose()


def _run(connection: object) -> None:
    context.configure(connection=connection)
    with context.begin_transaction():
        context.run_migrations()


asyncio.run(run_migrations())
