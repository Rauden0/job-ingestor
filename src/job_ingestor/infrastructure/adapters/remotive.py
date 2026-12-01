from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Payload,
    parse_items,
    parse_payload,
    remote_location,
)
from job_ingestor.infrastructure.http import Params


class RemotiveJob(Payload):
    id: int
    url: str
    title: str
    company_name: str
    candidate_required_location: str | None = None
    description: str = ""


class RemotiveJobs(Payload):
    jobs: tuple[object, ...] = ()


def parse_remotive(payload: object, source: Source) -> Result[Listing, ParseFailed]:
    board = parse_payload(RemotiveJobs, payload, source.key)
    if not board:
        return board
    jobs = parse_items(RemotiveJob, board.value.jobs, source.key)
    if not jobs:
        return jobs
    postings = tuple(_posting(job) for job in jobs.value.items)
    # the public API lists only the newest jobs (15 in November 2026), whatever `limit` asks
    return Ok(Listing(postings, complete=False))


def _posting(job: RemotiveJob) -> Posting:
    return Posting(
        external_id=str(job.id),
        url=job.url,
        title=job.title,
        company=job.company_name,
        location=remote_location(job.candidate_required_location or "Anywhere", remote=True),
        description_html=job.description,
    )


def remotive_params(source: Source) -> Params:
    return {"category": source.settings.category} if source.settings.category else {}
