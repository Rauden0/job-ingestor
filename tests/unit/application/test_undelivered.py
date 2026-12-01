import logging

import pytest

from job_ingestor.application.undelivered import ForgetUndeliveredPosting
from job_ingestor.domain.errors import StorageFailed
from job_ingestor.domain.posting import PostingRef
from job_ingestor.domain.result import Err, Ok
from job_ingestor.domain.source import SourceKind
from tests.unit.fakes import InMemoryFingerprintStore

POSTING = PostingRef(SourceKind.JOBSCZ, "jobs.cz", "7")


async def test_undelivered_posting_is_forgotten_by_every_source_sharing_its_key(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = InMemoryFingerprintStore(
        by_source={1: {"7": "a", "8": "b"}, 2: {"7": "c"}, 3: {"7": "d"}},
        sources_by_key={(SourceKind.JOBSCZ, "jobs.cz"): (1, 2)},
    )

    with caplog.at_level(logging.INFO):
        assert await ForgetUndeliveredPosting(store).execute(POSTING) == Ok(None)

    assert store.by_source == {1: {"8": "b"}, 2: {}, 3: {"7": "d"}}
    assert "forgot jobscz/jobs.cz/7" in caplog.text


async def test_storage_failure_is_returned() -> None:
    store = InMemoryFingerprintStore(fail_forget_with=StorageFailed("db down"))
    assert await ForgetUndeliveredPosting(store).execute(POSTING) == Err(StorageFailed("db down"))
