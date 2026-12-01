from xml.etree.ElementTree import Element

from job_ingestor.domain.errors import CrawlError, InvalidSourceConfig, ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import parse_xml
from job_ingestor.infrastructure.http import HttpClient

ATOM = "{http://www.w3.org/2005/Atom}"
CONTENT = "{http://purl.org/rss/1.0/modules/content/}encoded"


def parse_feed(xml: str, source: Source) -> Result[Listing, ParseFailed]:
    parsed = parse_xml(xml, source.key)
    if not parsed:
        return parsed
    root = parsed.value
    items = [_rss_item(item, source) for item in root.iter("item")]
    entries = [_atom_entry(entry, source) for entry in root.iter(f"{ATOM}entry")]
    postings = tuple(p for p in (*items, *entries) if p.external_id and p.url)
    # a feed shows its newest items; one that dropped out of it may still be open
    return Ok(Listing(postings, complete=False))


def _rss_item(item: Element, source: Source) -> Posting:
    link = item.findtext("link", "").strip()
    return Posting(
        external_id=(item.findtext("guid") or link).strip(),
        url=link,
        title=item.findtext("title", "").strip(),
        company=source.slug,
        location=item.findtext("location"),
        description_html=item.findtext(CONTENT) or item.findtext("description") or "",
    )


def _atom_entry(entry: Element, source: Source) -> Posting:
    link = entry.find(f"{ATOM}link")
    url = link.get("href", "") if link is not None else ""
    return Posting(
        external_id=(entry.findtext(f"{ATOM}id") or url).strip(),
        url=url,
        title=entry.findtext(f"{ATOM}title", "").strip(),
        company=source.slug,
        location=None,
        description_html=entry.findtext(f"{ATOM}content") or entry.findtext(f"{ATOM}summary") or "",
    )


class RssAdapter:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        feed_url = source.settings.feed_url
        if feed_url is None:
            return Err(InvalidSourceConfig("feed_url", "missing"))
        xml = await self._http.fetch_xml(feed_url)
        return xml.and_then(lambda text: parse_feed(text, source))
