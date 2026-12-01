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


class WorkableJob(Payload):
    shortcode: str
    title: str
    url: str
    city: str | None = None
    country: str | None = None
    telecommuting: bool = False
    description: str = ""


class WorkableAccount(Payload):
    name: str | None = None
    jobs: tuple[object, ...] = ()


def parse_workable(payload: object, source: Source) -> Result[Listing, ParseFailed]:
    account = parse_payload(WorkableAccount, payload, source.key)
    if not account:
        return account
    company = account.value.name or source.slug
    jobs = parse_items(WorkableJob, account.value.jobs, source.key)
    if not jobs:
        return jobs
    postings = tuple(_posting(job, company) for job in jobs.value.items)
    return Ok(Listing(postings, complete=jobs.value.complete))


def _posting(job: WorkableJob, company: str) -> Posting:
    place = ", ".join(p for p in (job.city, job.country) if p) or None
    location = remote_location(place, job.telecommuting)
    return Posting(job.shortcode, job.url, job.title, company, location, job.description)
