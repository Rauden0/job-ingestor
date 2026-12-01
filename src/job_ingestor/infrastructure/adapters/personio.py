from dataclasses import dataclass
from xml.etree.ElementTree import Element

from job_ingestor.domain.errors import CrawlError, ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import parse_xml, template
from job_ingestor.infrastructure.http import HttpClient


@dataclass(frozen=True, slots=True, kw_only=True)
class PersonioSettings:
    feed_url: str = template("slug")
    job_url: str = template("id", "slug")


def parse_personio(xml: str, source: Source, job_url: str) -> Result[Listing, ParseFailed]:
    parsed = parse_xml(xml, source.key)
    if not parsed:
        return parsed
    root = parsed.value
    positions = [p for p in root.iter("position") if p.findtext("id")]
    postings = tuple(_posting(position, source, job_url) for position in positions)
    return Ok(Listing(postings, complete=True))


def _posting(position: Element, source: Source, job_url: str) -> Posting:
    external_id = position.findtext("id", "")
    return Posting(
        external_id=external_id,
        url=job_url.format(slug=source.slug, id=external_id),
        title=position.findtext("name", ""),
        company=position.findtext("subcompany") or source.slug,
        location=position.findtext("office"),
        description_html="\n".join(_sections(position)),
    )


def _sections(position: Element) -> list[str]:
    return [
        f"<h3>{section.findtext('name', '')}</h3>{section.findtext('value', '')}"
        for section in position.iter("jobDescription")
    ]


class PersonioAdapter:
    def __init__(self, http: HttpClient, settings: PersonioSettings) -> None:
        self._http = http
        self._settings = settings

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        xml = await self._http.fetch_text(self._settings.feed_url.format(slug=source.slug))
        return xml.and_then(lambda text: parse_personio(text, source, self._settings.job_url))
