from dataclasses import dataclass

from pydantic import Field

from job_ingestor.domain.errors import CrawlError, FetchError, ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Payload,
    collect_each,
    parse_payload,
    remote_location,
    template,
    wants_location,
)
from job_ingestor.infrastructure.http import HttpClient


@dataclass(frozen=True, slots=True, kw_only=True)
class BambooHrSettings:
    careers_url: str = template("slug")


class BambooLocation(Payload):
    city: str | None = None
    state: str | None = None
    country: str | None = None


class BambooOpening(Payload):
    id: str | int
    title: str = Field(alias="jobOpeningName")
    location: BambooLocation | None = None
    ats_location: BambooLocation | None = Field(default=None, alias="atsLocation")
    is_remote: bool | None = Field(default=None, alias="isRemote")


class BambooList(Payload):
    result: tuple[BambooOpening, ...] = ()


class BambooDetailOpening(Payload):
    description: str = ""
    share_url: str | None = Field(default=None, alias="jobOpeningShareUrl")


class BambooDetailResult(Payload):
    opening: BambooDetailOpening = Field(alias="jobOpening")


class BambooDetail(Payload):
    result: BambooDetailResult


def parse_bamboo_list(
    payload: object, source: Source
) -> Result[tuple[BambooOpening, ...], ParseFailed]:
    board = parse_payload(BambooList, payload, source.key)
    if not board:
        return board
    openings = board.value.result
    return Ok(tuple(o for o in openings if wants_location(source, opening_location(o))))


def opening_location(opening: BambooOpening) -> str | None:
    place = opening.ats_location or opening.location
    parts = [p for p in (place.city, place.state, place.country) if p] if place else []
    return remote_location(", ".join(parts) or None, opening.is_remote)


def parse_bamboo_detail(
    payload: object, source: Source
) -> Result[BambooDetailOpening, ParseFailed]:
    detail = parse_payload(BambooDetail, payload, source.key)
    return detail.map(lambda d: d.result.opening)


def bamboo_posting(
    opening: BambooOpening,
    detail: BambooDetailOpening,
    source: Source,
    careers_url: str,
) -> Posting:
    url = f"{careers_url.format(slug=source.slug)}/{opening.id}"
    return Posting(
        external_id=str(opening.id),
        url=detail.share_url or url,
        title=opening.title,
        company=source.slug,
        location=opening_location(opening),
        description_html=detail.description,
    )


class BambooHrAdapter:
    def __init__(self, http: HttpClient, settings: BambooHrSettings) -> None:
        self._http = http
        self._settings = settings

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        payload = await self._http.get_json(f"{self._careers_url(source)}/list")
        openings = payload.and_then(lambda p: parse_bamboo_list(p, source))
        if not openings:
            return openings
        postings = await collect_each(openings.value, lambda o: self._posting(o, source))
        return postings.map(lambda p: Listing(p.items, complete=p.complete))

    async def _posting(
        self, opening: BambooOpening, source: Source
    ) -> Result[Posting, FetchError | ParseFailed]:
        url = f"{self._careers_url(source)}/{opening.id}/detail"
        payload = await self._http.get_json(url)
        detail = payload.and_then(lambda p: parse_bamboo_detail(p, source))
        return detail.map(lambda d: bamboo_posting(opening, d, source, self._settings.careers_url))

    def _careers_url(self, source: Source) -> str:
        return self._settings.careers_url.format(slug=source.slug)
