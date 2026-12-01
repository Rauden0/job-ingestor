import html

from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import Payload, parse_items, parse_payload


class GreenhouseLocation(Payload):
    name: str | None = None


class GreenhouseJob(Payload):
    id: int
    title: str
    absolute_url: str
    location: GreenhouseLocation | None = None
    content: str | None = None
    company_name: str | None = None


class GreenhouseBoard(Payload):
    jobs: tuple[object, ...] = ()


def parse_greenhouse(payload: object, source: Source) -> Result[Listing, ParseFailed]:
    board = parse_payload(GreenhouseBoard, payload, source.key)
    if not board:
        return board
    jobs = parse_items(GreenhouseJob, board.value.jobs, source.key)
    if not jobs:
        return jobs
    postings = tuple(_posting(job, source) for job in jobs.value.items)
    return Ok(Listing(postings, complete=jobs.value.complete))


def _posting(job: GreenhouseJob, source: Source) -> Posting:
    return Posting(
        external_id=str(job.id),
        url=job.absolute_url,
        title=job.title,
        company=(job.company_name or "").strip() or source.slug,
        location=job.location.name if job.location else None,
        description_html=html.unescape(job.content or ""),
    )
