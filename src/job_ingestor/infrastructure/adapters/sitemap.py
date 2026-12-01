from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from urllib.parse import urlsplit
from xml.etree.ElementTree import Element

from job_ingestor.domain.errors import (
    CrawlError,
    FetchError,
    FetchFailed,
    InvalidSourceConfig,
    ParseFailed,
)
from job_ingestor.domain.patterns import pattern_matches
from job_ingestor.domain.posting import Listing
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import collect_each, parse_xml
from job_ingestor.infrastructure.adapters.jsonld import extract_job_postings
from job_ingestor.infrastructure.http import USER_AGENT, HttpClient, mark_foreign_host
from job_ingestor.infrastructure.robots import RobotsTxt, parse_robots

SITEMAP_NS = "{http://www.sitemaps.org/schemas/sitemap/0.9}"
# Pages on further hosts are skipped and the listing is marked incomplete.
MAX_ROBOTS_ORIGINS = 5


@dataclass(frozen=True, slots=True, kw_only=True)
class SitemapSettings:
    default_max_pages: int
    max_child_sitemaps: int


@dataclass(frozen=True, slots=True)
class Sitemap:
    pages: tuple[str, ...]
    children: tuple[str, ...]
    # `<lastmod>` of the pages and children that give a readable one
    lastmod: Mapping[str, datetime] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class PageUrls:
    pages: tuple[str, ...]
    truncated: bool
    lastmod: Mapping[str, datetime] = field(default_factory=dict)


def parse_sitemap(xml: str, source: Source) -> Result[Sitemap, ParseFailed]:
    parsed = parse_xml(xml, source.key)
    if not parsed:
        return parsed
    root = parsed.value
    # Any other document, an error page served as XHTML say, would read as a sitemap that
    # lists nothing, and an empty complete listing closes postings.
    if root.tag not in (f"{SITEMAP_NS}urlset", f"{SITEMAP_NS}sitemapindex"):
        return Err(ParseFailed(source.key, f"not a sitemap: root element {root.tag[:200]}"))
    locations = tuple(
        (node.text or "").strip() for node in root.iter(f"{SITEMAP_NS}loc") if node.text
    )
    lastmod = _lastmod_by_location(root)
    if root.tag == f"{SITEMAP_NS}sitemapindex":
        return Ok(Sitemap(pages=(), children=locations, lastmod=lastmod))
    return Ok(Sitemap(pages=locations, children=(), lastmod=lastmod))


def _lastmod_by_location(root: Element) -> dict[str, datetime]:
    entries = ((entry.findtext(f"{SITEMAP_NS}loc"), entry) for entry in root)
    dated = (
        (loc.strip(), parse_lastmod(entry.findtext(f"{SITEMAP_NS}lastmod")))
        for loc, entry in entries
        if loc
    )
    return {loc: when for loc, when in dated if when is not None}


def parse_lastmod(text: str | None) -> datetime | None:
    """W3C datetime as sitemaps write it, in UTC; a date or a time without a zone is taken as
    UTC, one that cannot be read or moved to UTC (year 1 at +05:00) as missing."""
    try:
        value = datetime.fromisoformat((text or "").strip())
        return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
    except (ValueError, OverflowError):
        return None


def newest_first(urls: tuple[str, ...], lastmod: Mapping[str, datetime]) -> tuple[str, ...]:
    """Newest `lastmod` first, undated ones last, each in sitemap order; so a cut at a limit
    keeps the newest postings instead of the first ones in the file."""
    dated = sorted((url for url in urls if url in lastmod), key=lastmod.__getitem__, reverse=True)
    return (*dated, *(url for url in urls if url not in lastmod))


def robots_parser(robots_txt: str) -> RobotsTxt:
    return parse_robots(robots_txt, USER_AGENT)


@dataclass(frozen=True, slots=True)
class RobotsRules:
    """robots.txt of every origin the selected pages live on; pages elsewhere are refused."""

    by_origin: Mapping[str, RobotsTxt]

    def allows(self, url: str) -> bool:
        robots = self.by_origin.get(origin(url) or "")
        return robots is not None and robots.allows(url)


def matching_pages(urls: tuple[str, ...], source: Source) -> tuple[str, ...]:
    pattern = source.settings.url_pattern
    return tuple(dict.fromkeys(u for u in urls if pattern is None or pattern_matches(pattern, u)))


def select_pages(urls: tuple[str, ...], source: Source, robots: RobotsRules) -> tuple[str, ...]:
    return tuple(url for url in matching_pages(urls, source) if robots.allows(url))


def origin(url: str) -> str | None:
    try:
        parts = urlsplit(url)
    except ValueError:
        return None
    return f"{parts.scheme}://{parts.netloc}" if parts.scheme and parts.netloc else None


def _no_robots_file(error: FetchError) -> bool:
    return isinstance(error, FetchFailed) and error.status is not None and 400 <= error.status < 500


class SitemapAdapter:
    def __init__(self, http: HttpClient, settings: SitemapSettings) -> None:
        self._http = http
        self._settings = settings

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        sitemap_url = source.settings.sitemap_url
        if sitemap_url is None:
            return Err(InvalidSourceConfig("sitemap_url", "missing"))
        listing = await self._listing(sitemap_url, source)
        # child sitemaps, pages and their robots.txt may live on any host
        return listing.map_err(lambda error: mark_foreign_host(error, sitemap_url))

    async def _listing(self, sitemap_url: str, source: Source) -> Result[Listing, CrawlError]:
        listed = await self._page_urls(sitemap_url, source)
        if not listed:
            return listed
        candidates = matching_pages(listed.value.pages, source)
        origins = tuple(dict.fromkeys(o for o in map(origin, candidates) if o))
        robots = await self._robots(origins[:MAX_ROBOTS_ORIGINS])
        if not robots:
            return robots
        limit = source.settings.max_pages or self._settings.default_max_pages
        allowed = tuple(url for url in candidates if robots.value.allows(url))
        selected = newest_first(allowed, listed.value.lastmod)
        truncated = (
            listed.value.truncated
            or len(selected) > limit
            or len(origins) > len(robots.value.by_origin)
        )
        return await self._crawl(selected[:limit], source, truncated=truncated)

    async def _page_urls(self, sitemap_url: str, source: Source) -> Result[PageUrls, CrawlError]:
        """A child sitemap that fails, is beyond `max_child_sitemaps` or is itself an index
        (only one level is followed) leaves its pages out, so the listing must not claim to be
        complete."""
        root = await self._sitemap(sitemap_url, source)
        if not root:
            return root
        ordered = newest_first(root.value.children, root.value.lastmod)
        wanted = ordered[: self._settings.max_child_sitemaps]
        children = await collect_each(
            wanted, lambda url: self._sitemap(url, source), missing_is_failure=True
        )
        if not children:
            return children
        nested = children.value.items
        pages = root.value.pages + tuple(url for child in nested for url in child.pages)
        lastmod = {
            url: when for sitemap in (root.value, *nested) for url, when in sitemap.lastmod.items()
        }
        truncated = (
            not children.value.complete
            or len(root.value.children) > len(wanted)
            or any(child.children for child in nested)
        )
        return Ok(PageUrls(pages, truncated, lastmod))

    async def _sitemap(self, url: str, source: Source) -> Result[Sitemap, CrawlError]:
        xml = await self._http.fetch_sitemap(url)
        return xml.and_then(lambda text: parse_sitemap(text, source))

    async def _robots(self, origins: tuple[str, ...]) -> Result[RobotsRules, FetchError]:
        """A missing robots.txt (4xx) allows everything. One that cannot be read (5xx, network)
        fails the crawl: RFC 9309 says to assume everything is disallowed, and an empty but
        complete listing would make JobMatcher close every posting of the source."""
        by_origin: dict[str, RobotsTxt] = {}
        for site in origins:
            text = await self._http.fetch_text(f"{site}/robots.txt")
            if not text and not _no_robots_file(text.error):
                return text
            by_origin[site] = robots_parser(text.unwrap_or(""))
        return Ok(RobotsRules(by_origin))

    async def _crawl(
        self, urls: tuple[str, ...], source: Source, truncated: bool
    ) -> Result[Listing, CrawlError]:
        pages = await collect_each(urls, self._http.get_page)
        if not pages:
            return pages
        postings = tuple(
            posting
            for page in pages.value.items
            for posting in extract_job_postings(page, source.slug)
        )
        return Ok(Listing(postings, complete=pages.value.complete and not truncated))
