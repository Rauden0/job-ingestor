from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Payload,
    Workplace,
    joined_locations,
    parse_items,
    parse_payload,
    workplace_location,
)

_WORKPLACES = {
    "OnSite": Workplace.ONSITE,
    "Hybrid": Workplace.HYBRID,
    "Remote": Workplace.REMOTE,
}


class AshbySecondaryLocation(Payload):
    location: str | None = None


class AshbyJob(Payload):
    id: str
    title: str
    jobUrl: str
    location: str | None = None
    secondaryLocations: tuple[AshbySecondaryLocation, ...] | None = None
    isRemote: bool | None = None
    workplaceType: str | None = None
    descriptionHtml: str = ""


class AshbyBoard(Payload):
    jobs: tuple[object, ...] = ()


def parse_ashby(payload: object, source: Source) -> Result[Listing, ParseFailed]:
    board = parse_payload(AshbyBoard, payload, source.key)
    if not board:
        return board
    jobs = parse_items(AshbyJob, board.value.jobs, source.key)
    if not jobs:
        return jobs
    postings = tuple(_posting(job, source) for job in jobs.value.items)
    return Ok(Listing(postings, complete=jobs.value.complete))


def _posting(job: AshbyJob, source: Source) -> Posting:
    return Posting(
        external_id=job.id,
        url=job.jobUrl,
        title=job.title,
        company=source.slug,
        location=workplace_location(_place(job), _workplace(job)),
        description_html=job.descriptionHtml,
    )


def _place(job: AshbyJob) -> str | None:
    secondary = (place.location for place in job.secondaryLocations or ())
    return joined_locations((job.location, *secondary))


def _workplace(job: AshbyJob) -> Workplace:
    """`isRemote` is also set for hybrid jobs; `workplaceType` tells them apart."""
    if job.workplaceType in _WORKPLACES:
        return _WORKPLACES[job.workplaceType]
    return Workplace.REMOTE if job.isRemote else Workplace.ONSITE
