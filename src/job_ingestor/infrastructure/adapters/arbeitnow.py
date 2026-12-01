from dataclasses import dataclass

from job_ingestor.domain.errors import CrawlError, FetchError, ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Batch,
    Payload,
    collect_pages,
    parse_items,
    parse_payload,
    remote_location,
    template,
)
from job_ingestor.infrastructure.http import HttpClient


@dataclass(frozen=True, slots=True, kw_only=True)
class ArbeitnowSettings:
    api_url: str = template()
    default_max_pages: int


class ArbeitnowJob(Payload):
    slug: str
    company_name: str
    title: str
    url: str
    location: str | None = None
    remote: bool = False
    description: str = ""


class ArbeitnowLinks(Payload):
    next: str | None = None


class ArbeitnowPage(Payload):
    data: tuple[object, ...] = ()
    links: ArbeitnowLinks = ArbeitnowLinks()


def to_posting(job: ArbeitnowJob) -> Posting:
    location = remote_location(job.location, job.remote)
    return Posting(job.slug, job.url, job.title, job.company_name, location, job.description)


class ArbeitnowAdapter:
    def __init__(self, http: HttpClient, settings: ArbeitnowSettings) -> None:
        self._http = http
        self._settings = settings

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        max_pages = source.settings.max_pages or self._settings.default_max_pages
        jobs = await collect_pages(lambda number: self._page(source, number + 1), max_pages)
        return jobs.map(lambda j: Listing(tuple(map(to_posting, j.items)), complete=j.complete))

    async def _page(
        self, source: Source, page_no: int
    ) -> Result[Batch[ArbeitnowJob], FetchError | ParseFailed]:
        payload = await self._http.get_json(self._settings.api_url, {"page": page_no})
        page = payload.and_then(lambda p: parse_payload(ArbeitnowPage, p, source.key))
        if not page:
            return page
        jobs = parse_items(ArbeitnowJob, page.value.data, source.key)
        last = page.value.links.next is None
        return jobs.map(lambda j: Batch(j.items, last=last, complete=j.complete))
