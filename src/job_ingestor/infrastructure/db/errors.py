from sqlalchemy.exc import SQLAlchemyError

from job_ingestor.domain.errors import StorageFailed

DB_ERRORS: tuple[type[Exception], ...] = (SQLAlchemyError, OSError)


def storage_failed(exc: Exception) -> StorageFailed:
    return StorageFailed(f"{type(exc).__name__}: {exc}"[:500])
