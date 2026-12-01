import re
from dataclasses import dataclass

from job_ingestor.domain.errors import CrawlError, FetchError, ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Collected,
    OffsetPage,
    Payload,
    collect_each,
    collect_offset_pages,
    joined_locations,
    parse_payload,
    template,
    wants_location,
)
from job_ingestor.infrastructure.http import HttpClient

_DIGIT_RE = re.compile(r"\d")


@dataclass(frozen=True, slots=True, kw_only=True)
class WorkdaySettings:
    api_url: str = template("host", "site", "slug")
    site_url: str = template("host", "site", "slug")
    page_size: int
    default_max_pages: int


class WorkdaySummary(Payload):
    externalPath: str
    locationsText: str | None = None


class WorkdayPage(Payload):
    total: int = 0
    jobPostings: tuple[WorkdaySummary, ...] = ()


class WorkdayPostingInfo(Payload):
    title: str
    jobReqId: str | None = None
    externalUrl: str | None = None
    location: str | None = None
    additionalLocations: tuple[str, ...] = ()
    jobDescription: str = ""


class WorkdayDetail(Payload):
    jobPostingInfo: WorkdayPostingInfo


def parse_workday_page(payload: object, source: Source) -> Result[WorkdayPage, ParseFailed]:
    return parse_payload(WorkdayPage, payload, source.key)


def parse_workday_detail(
    payload: object,
    summary: WorkdaySummary,
    source: Source,
    settings: WorkdaySettings,
) -> Result[Posting, ParseFailed]:
    detail = parse_payload(WorkdayDetail, payload, source.key)
    if not detail:
        return detail
    info = detail.value.jobPostingInfo
    return Ok(
        Posting(
            external_id=info.jobReqId or summary.externalPath,
            url=info.externalUrl or f"{_fill(settings.site_url, source)}{summary.externalPath}",
            title=info.title,
            company=source.slug,
            location=joined_locations((info.location, *info.additionalLocations))
            or summary.locationsText,
            description_html=info.jobDescription,
        )
    )


def needs_detail(source: Source, summary: WorkdaySummary) -> bool:
    """The summary names one location, or only counts them in the board's language ("2
    Locations", "2 Standorte", "Počet míst: 2"); the detail lists them all. A detail is
    skipped only for a summary naming one location the filter rejects."""
    text = summary.locationsText
    if not text or _DIGIT_RE.search(text):
        return True
    return wants_location(source, text)


def _fill(url_template: str, source: Source) -> str:
    return url_template.format(
        host=source.settings.host, slug=source.slug, site=source.settings.site
    )


class WorkdayAdapter:
    def __init__(self, http: HttpClient, settings: WorkdaySettings) -> None:
        self._http = http
        self._settings = settings

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        summaries = await self._list(source)
        if not summaries:
            return summaries
        wanted = [s for s in summaries.value.items if needs_detail(source, s)]
        details = await collect_each(wanted, lambda summary: self._detail(source, summary))
        if not details:
            return details
        complete = summaries.value.complete and details.value.complete
        return Ok(Listing(details.value.items, complete=complete))

    async def _list(
        self, source: Source
    ) -> Result[Collected[WorkdaySummary], FetchError | ParseFailed]:
        max_pages = source.settings.max_pages or self._settings.default_max_pages
        return await collect_offset_pages(
            lambda offset: self._page(source, offset), self._settings.page_size, max_pages
        )

    async def _page(
        self, source: Source, offset: int
    ) -> Result[OffsetPage[WorkdaySummary], FetchError | ParseFailed]:
        body = {
            "appliedFacets": {},
            "limit": self._settings.page_size,
            "offset": offset,
            "searchText": source.settings.search_text or "",
        }
        payload = await self._http.post_json(f"{_fill(self._settings.api_url, source)}/jobs", body)
        page = payload.and_then(lambda p: parse_workday_page(p, source))
        return page.map(lambda p: OffsetPage(p.jobPostings, p.total))

    async def _detail(
        self, source: Source, summary: WorkdaySummary
    ) -> Result[Posting, FetchError | ParseFailed]:
        url = f"{_fill(self._settings.api_url, source)}{summary.externalPath}"
        payload = await self._http.get_json(url)
        return payload.and_then(lambda p: parse_workday_detail(p, summary, source, self._settings))
