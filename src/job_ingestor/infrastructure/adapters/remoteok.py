from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import Payload, parse_items, remote_location


class RemoteOkJob(Payload):
    id: str
    url: str
    position: str
    company: str
    location: str | None = None
    description: str = ""


def parse_remoteok(payload: object, source: Source) -> Result[Listing, ParseFailed]:
    if not isinstance(payload, list):
        return Err(ParseFailed(source.key, "expected a list"))
    jobs = [
        {**item, "id": str(item["id"])}
        for item in payload
        if isinstance(item, dict) and "position" in item and item.get("id") is not None
    ]
    parsed = parse_items(RemoteOkJob, jobs, source.key)
    if not parsed:
        return parsed
    postings = tuple(_posting(job) for job in parsed.value.items)
    # the API lists only the 100 newest jobs: one missing from it may still be open
    return Ok(Listing(postings, complete=False))


def _posting(job: RemoteOkJob) -> Posting:
    return Posting(
        external_id=job.id,
        url=job.url,
        title=job.position,
        company=job.company,
        location=remote_location(job.location or "Worldwide", remote=True),
        description_html=job.description,
    )
