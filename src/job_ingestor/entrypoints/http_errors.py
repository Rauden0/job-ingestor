from datetime import datetime

from fastapi import HTTPException, status

from job_ingestor.domain.errors import (
    AdapterNotAvailable,
    CrawlInProgress,
    FetchFailed,
    IngestError,
    InvalidAdapterSetting,
    InvalidSourceConfig,
    RateLimited,
    SourceAlreadyRegistered,
    SourceNotDetected,
    SourceNotFound,
)


def status_for(error: IngestError) -> int:
    match error:
        case SourceNotFound() | SourceNotDetected() | AdapterNotAvailable():
            return status.HTTP_404_NOT_FOUND
        case SourceAlreadyRegistered() | CrawlInProgress():
            return status.HTTP_409_CONFLICT
        case InvalidSourceConfig() | InvalidAdapterSetting():
            return status.HTTP_422_UNPROCESSABLE_CONTENT
        case FetchFailed() | RateLimited():
            return status.HTTP_502_BAD_GATEWAY
        case _:
            return status.HTTP_503_SERVICE_UNAVAILABLE


def http_error(error: IngestError) -> HTTPException:
    detail = {"error": type(error).__name__, **_fields(error)}
    return HTTPException(status_code=status_for(error), detail=detail)


def _fields(error: IngestError) -> dict[str, object]:
    return {name: _jsonable(getattr(error, name)) for name in error.__dataclass_fields__}


def _jsonable(value: object) -> object:
    return value.isoformat() if isinstance(value, datetime) else value
