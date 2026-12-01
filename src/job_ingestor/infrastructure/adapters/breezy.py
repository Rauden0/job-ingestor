from dataclasses import replace

from job_ingestor.domain.errors import CrawlError, FetchError, ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Payload,
    collect_each,
    parse_list,
    remote_location,
    wants_location,
)
from job_ingestor.infrastructure.adapters.json_board import SlugApiSettings
from job_ingestor.infrastructure.adapters.jsonld import extract_job_postings
from job_ingestor.infrastructure.http import HttpClient, Page, mark_foreign_host


class BreezyLocation(Payload):
    name: str | None = None
    is_remote: bool = False


class BreezyCompany(Payload):
    name: str | None = None


class BreezyJob(Payload):
    id: str
    name: str
    url: str
    location: BreezyLocation | None = None
    company: BreezyCompany | None = None
    description: str = ""


def parse_breezy(payload: object, source: Source) -> Result[Listing, ParseFailed]:
    jobs = parse_list(BreezyJob, payload, source.key)
    if not jobs:
        return jobs
    postings = tuple(_posting(job, source) for job in jobs.value.items)
    return Ok(Listing(postings, complete=jobs.value.complete))


def _posting(job: BreezyJob, source: Source) -> Posting:
    return Posting(
        external_id=job.id,
        url=job.url,
        title=job.name,
        company=(job.company.name if job.company else None) or source.slug,
        location=_location(job.location),
        description_html=job.description,
    )


def _location(location: BreezyLocation | None) -> str | None:
    if location is None:
        return None
    return remote_location(location.name or None, location.is_remote)


def page_description(page: Page) -> str | None:
    """The description of a posting page, from its schema.org JobPosting."""
    descriptions = (p.description_html for p in extract_job_postings(page, ""))
    return next((text for text in descriptions if text), None)


class BreezyAdapter:
    """`/json` lists the postings without their descriptions; each posting's page carries
    one in its JobPosting JSON-LD. A page without it leaves the posting out (listing
    incomplete), so an empty description never replaces the real one downstream."""

    def __init__(self, http: HttpClient, settings: SlugApiSettings) -> None:
        self._http = http
        self._settings = settings

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        payload = await self._http.get_json(self._api_url(source))
        board = payload.and_then(lambda p: parse_breezy(p, source))
        if not board:
            return board
        wanted = [p for p in board.value.postings if wants_location(source, p.location)]
        postings = await collect_each(wanted, lambda posting: self._described(source, posting))
        if not postings:
            return postings
        complete = board.value.complete and postings.value.complete
        return Ok(Listing(postings.value.items, complete=complete))

    def _api_url(self, source: Source) -> str:
        return self._settings.api_url.format(slug=source.slug)

    async def _described(
        self, source: Source, posting: Posting
    ) -> Result[Posting, FetchError | ParseFailed]:
        page = await self._http.get_page(posting.url)
        if not page:
            # the posting URLs come from the feed, so they may name any host
            return page.map_err(lambda error: mark_foreign_host(error, self._api_url(source)))
        description = page_description(page.value)
        if description is None:
            return Err(ParseFailed(source.key, f"{posting.url} has no JobPosting description"))
        return Ok(replace(posting, description_html=description))
