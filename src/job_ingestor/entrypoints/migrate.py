import asyncio
from collections.abc import Iterable

from alembic.config import Config
from alembic.runtime.migration import MigrationContext
from alembic.script import ScriptDirectory
from sqlalchemy import Connection
from sqlalchemy.ext.asyncio import create_async_engine

from alembic import command
from job_ingestor.log import get_logger

log = get_logger(__name__)


def unknown_revisions(script: ScriptDirectory, current: Iterable[str]) -> tuple[str, ...]:
    """Revisions the database is at that this image's migrations do not contain: a newer
    release migrated it."""
    known = {revision.revision for revision in script.walk_revisions()}
    return tuple(revision for revision in current if revision not in known)


async def current_revisions(database_url: str) -> tuple[str, ...]:
    engine = create_async_engine(database_url)
    try:
        async with engine.connect() as connection:
            return await connection.run_sync(_heads)
    finally:
        await engine.dispose()


def _heads(connection: Connection) -> tuple[str, ...]:
    return tuple(MigrationContext.configure(connection).get_current_heads())


def migrate(config: Config, database_url: str) -> int:
    """`alembic upgrade head`, except on a database a newer release has migrated: rolling
    back to an older image then keeps the newer schema, which every migration must leave
    usable by the release before it (deploy/README.md, "Roll back")."""
    script = ScriptDirectory.from_config(config)
    newer = unknown_revisions(script, asyncio.run(current_revisions(database_url)))
    if newer:
        log.warning(
            "the database is at revision %s, newer than this image's head %s: a later release "
            "migrated it; not upgrading",
            ", ".join(newer),
            ", ".join(script.get_heads()),
        )
        return 0
    command.upgrade(config, "head")
    return 0
