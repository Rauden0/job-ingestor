import pytest

from job_ingestor.domain.errors import (
    AdapterNotAvailable,
    FetchFailed,
    IngestError,
    InvalidAdapterSetting,
    InvalidSourceConfig,
    PublishFailed,
    RateLimited,
    SourceAlreadyRegistered,
    SourceNotDetected,
    SourceNotFound,
    StorageFailed,
)
from job_ingestor.entrypoints.http_errors import http_error, status_for


@pytest.mark.parametrize(
    ("error", "status"),
    [
        (SourceNotFound(1), 404),
        (SourceNotDetected("https://x"), 404),
        (AdapterNotAvailable("x"), 404),
        (SourceAlreadyRegistered("lever", "acme"), 409),
        (InvalidSourceConfig("slug", "bad"), 422),
        (InvalidAdapterSetting("breezy", "api_url", "missing"), 422),
        (FetchFailed("https://x", 500, "boom"), 502),
        (RateLimited("https://x", 60.0), 502),
        (StorageFailed("db down"), 503),
        (PublishFailed("broker down"), 503),
    ],
)
def test_status_for_maps_each_error(error: IngestError, status: int) -> None:
    assert status_for(error) == status


def test_http_error_carries_error_name_and_fields() -> None:
    exception = http_error(FetchFailed("https://x", 500, "boom"))
    assert exception.status_code == 502
    detail: object = exception.detail
    assert detail == {
        "error": "FetchFailed",
        "url": "https://x",
        "status": 500,
        "reason": "boom",
    }
