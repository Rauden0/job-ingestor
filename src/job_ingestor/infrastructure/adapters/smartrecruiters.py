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
    parse_payload,
    remote_location,
    template,
    wants_location,
)
from job_ingestor.infrastructure.http import HttpClient

SECTION_ORDER = ("companyDescription", "jobDescription", "qualifications", "additionalInformation")


@dataclass(frozen=True, slots=True, kw_only=True)
class SmartRecruitersSettings:
    api_url: str = template("slug")
    job_url: str = template("id", "slug")
    page_size: int
    default_max_pages: int


class SmartRecruitersLocation(Payload):
    city: str | None = None
    country: str | None = None
    remote: bool = False


class SmartRecruitersCompany(Payload):
    name: str | None = None


class SmartRecruitersSummary(Payload):
    id: str
    name: str
    company: SmartRecruitersCompany = SmartRecruitersCompany()
    location: SmartRecruitersLocation = SmartRecruitersLocation()


class SmartRecruitersPage(Payload):
    totalFound: int = 0
    content: tuple[SmartRecruitersSummary, ...] = ()


class SmartRecruitersSection(Payload):
    title: str = ""
    text: str = ""


class SmartRecruitersJobAd(Payload):
    sections: dict[str, SmartRecruitersSection] = {}


class SmartRecruitersDetail(Payload):
    postingUrl: str | None = None
    jobAd: SmartRecruitersJobAd = SmartRecruitersJobAd()


def location_text(location: SmartRecruitersLocation) -> str | None:
    parts = [p for p in (location.city, location.country) if p]
    return remote_location(", ".join(parts) or None, location.remote)


def parse_smartrecruiters_detail(
    payload: object,
    summary: SmartRecruitersSummary,
    source: Source,
    job_url: str,
) -> Result[Posting, ParseFailed]:
    detail = parse_payload(SmartRecruitersDetail, payload, source.key)
    if not detail:
        return detail
    sections = detail.value.jobAd.sections
    body = "\n".join(
        f"<h3>{sections[name].title}</h3>{sections[name].text}"
        for name in SECTION_ORDER
        if name in sections
    )
    return Ok(
        Posting(
            external_id=summary.id,
            url=detail.value.postingUrl or job_url.format(slug=source.slug, id=summary.id),
            title=summary.name,
            company=summary.company.name or source.slug,
            location=location_text(summary.location),
            description_html=body,
        )
    )


class SmartRecruitersAdapter:
    def __init__(self, http: HttpClient, settings: SmartRecruitersSettings) -> None:
        self._http = http
        self._settings = settings

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        summaries = await self._list(source)
        if not summaries:
            return summaries
        wanted = [
            s for s in summaries.value.items if wants_location(source, location_text(s.location))
        ]
        details = await collect_each(wanted, lambda summary: self._detail(source, summary))
        if not details:
            return details
        complete = summaries.value.complete and details.value.complete
        return Ok(Listing(details.value.items, complete=complete))

    async def _list(
        self, source: Source
    ) -> Result[Collected[SmartRecruitersSummary], FetchError | ParseFailed]:
        max_pages = source.settings.max_pages or self._settings.default_max_pages
        return await collect_offset_pages(
            lambda offset: self._page(source, offset), self._settings.page_size, max_pages
        )

    async def _page(
        self, source: Source, offset: int
    ) -> Result[OffsetPage[SmartRecruitersSummary], FetchError | ParseFailed]:
        params = {"limit": self._settings.page_size, "offset": offset}
        payload = await self._http.get_json(self._api_url(source), params)
        page = payload.and_then(lambda p: parse_payload(SmartRecruitersPage, p, source.key))
        return page.map(lambda p: OffsetPage(p.content, p.totalFound))

    async def _detail(
        self, source: Source, summary: SmartRecruitersSummary
    ) -> Result[Posting, FetchError | ParseFailed]:
        payload = await self._http.get_json(f"{self._api_url(source)}/{summary.id}")
        return payload.and_then(
            lambda p: parse_smartrecruiters_detail(p, summary, source, self._settings.job_url)
        )

    def _api_url(self, source: Source) -> str:
        return self._settings.api_url.format(slug=source.slug)
