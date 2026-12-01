from job_ingestor.application.ports import FingerprintStore
from job_ingestor.domain.errors import StorageFailed
from job_ingestor.domain.posting import PostingRef
from job_ingestor.domain.result import Result
from job_ingestor.log import get_logger

log = get_logger(__name__)


class ForgetUndeliveredPosting:
    """A posting JobMatcher never accepted must not count as published: the crawl publishes
    only postings whose fingerprint changed, so a dead-lettered one would stay missing until
    its ad changes (job-matcher R87). Forgetting its fingerprint makes the next crawl of its
    source send it again."""

    def __init__(self, fingerprints: FingerprintStore) -> None:
        self._fingerprints = fingerprints

    async def execute(self, posting: PostingRef) -> Result[None, StorageFailed]:
        forgotten = await self._fingerprints.forget_undelivered(posting)
        if forgotten:
            log.info(
                "forgot %s/%s/%s: the next crawl sends it again",
                posting.kind,
                posting.source_key,
                posting.external_id,
            )
        return forgotten
