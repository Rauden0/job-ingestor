import html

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


class PinpointLocation(Payload):
    name: str | None = None
    city: str | None = None


class PinpointJob(Payload):
    id: str | int
    title: str
    url: str
    description: str = ""
    key_responsibilities: str | None = None
    key_responsibilities_header: str | None = None
    skills_knowledge_expertise: str | None = None
    skills_knowledge_expertise_header: str | None = None
    benefits: str | None = None
    benefits_header: str | None = None
    location: PinpointLocation | None = None
    workplace_type: str | None = None


class PinpointBoard(Payload):
    data: tuple[object, ...] = ()


def parse_pinpoint(payload: object, source: Source) -> Result[Listing, ParseFailed]:
    board = parse_payload(PinpointBoard, payload, source.key)
    if not board:
        return board
    jobs = parse_items(PinpointJob, board.value.data, source.key)
    if not jobs:
        return jobs
    postings = tuple(_posting(job, source) for job in jobs.value.items)
    return Ok(Listing(postings, complete=jobs.value.complete))


def _posting(job: PinpointJob, source: Source) -> Posting:
    return Posting(
        external_id=str(job.id),
        url=job.url,
        title=job.title,
        company=source.slug,
        location=_location(job),
        description_html=_description(job),
    )


def _description(job: PinpointJob) -> str:
    sections = (
        (job.key_responsibilities_header or "Key responsibilities", job.key_responsibilities),
        (
            job.skills_knowledge_expertise_header or "Skills, knowledge and expertise",
            job.skills_knowledge_expertise,
        ),
        (job.benefits_header or "Benefits", job.benefits),
    )
    parts = [f"<h3>{html.escape(header)}</h3>{body}" for header, body in sections if body]
    return "\n".join(part for part in (job.description, *parts) if part)


def _location(job: PinpointJob) -> str | None:
    place = job.location.name or job.location.city if job.location else None
    return remote_location(place or None, job.workplace_type == "remote")
