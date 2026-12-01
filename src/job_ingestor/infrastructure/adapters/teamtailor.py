from dataclasses import dataclass
from xml.etree.ElementTree import Element

from job_ingestor.domain.errors import CrawlError, ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Batch,
    Workplace,
    collect_pages,
    parse_xml,
    template,
    workplace_location,
)
from job_ingestor.infrastructure.http import HttpClient

_LOCATION_TAGS = ("city", "country")


@dataclass(frozen=True, slots=True, kw_only=True)
class TeamtailorSettings:
    default_host: str = template("slug")
    feed_url: str = template("host")
    page_size: int
    default_max_pages: int


def feed_url(source: Source, settings: TeamtailorSettings) -> str:
    host = source.settings.host or settings.default_host.format(slug=source.slug)
    return settings.feed_url.format(host=host)


def parse_teamtailor(
    xml: str, source: Source, page_size: int
) -> Result[Batch[Posting], ParseFailed]:
    parsed = parse_xml(xml, source.key)
    if not parsed:
        return parsed
    items = list(parsed.value.iter("item"))
    postings = (_posting(item, source) for item in items)
    return Ok(Batch(tuple(p for p in postings if p.url), last=len(items) < page_size))


def _posting(item: Element, source: Source) -> Posting:
    link = item.findtext("link", "").strip()
    return Posting(
        external_id=(item.findtext("guid") or link).strip(),
        url=link,
        title=item.findtext("title", "").strip(),
        company=source.slug,
        location=_location(item),
        description_html=item.findtext("description") or "",
    )


def _location(item: Element) -> str | None:
    parts = [
        (node.text or "").strip()
        for node in item.iter()
        if _local_name(node.tag) in _LOCATION_TAGS and node.text
    ]
    statuses = [
        (node.text or "").strip() for node in item.iter() if _local_name(node.tag) == "remoteStatus"
    ]
    place = ", ".join(dict.fromkeys(p for p in parts if p)) or None
    return workplace_location(place, _workplace(statuses[0] if statuses else ""))


def _workplace(remote_status: str) -> Workplace:
    """Teamtailor's `remoteStatus`: none, hybrid, temporary or fully."""
    if remote_status in ("", "none"):
        return Workplace.ONSITE
    return Workplace.HYBRID if remote_status == "hybrid" else Workplace.REMOTE


def _local_name(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


class TeamtailorAdapter:
    def __init__(self, http: HttpClient, settings: TeamtailorSettings) -> None:
        self._http = http
        self._settings = settings

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        max_pages = source.settings.max_pages or self._settings.default_max_pages
        postings = await collect_pages(lambda number: self._page(source, number), max_pages)
        return postings.map(lambda p: Listing(p.items, complete=p.complete))

    async def _page(self, source: Source, number: int) -> Result[Batch[Posting], CrawlError]:
        page_size = self._settings.page_size
        params = {"per_page": str(page_size), "offset": str(number * page_size)}
        response = await self._http.get_page(feed_url(source, self._settings), params)
        return response.and_then(lambda r: parse_teamtailor(r.text, source, page_size))
