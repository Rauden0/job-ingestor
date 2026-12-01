import html
import re
from dataclasses import dataclass
from html.parser import HTMLParser
from urllib.parse import parse_qs, urlsplit

from job_ingestor.domain.errors import CrawlError, FetchError, ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Batch,
    Collected,
    collect_each,
    collect_pages,
    element_bodies,
    template,
    wants_location,
)
from job_ingestor.infrastructure.http import HttpClient, Params
from job_ingestor.log import get_logger


@dataclass(frozen=True, slots=True, kw_only=True)
class JobsCzSettings:
    base_url: str = template()
    default_max_pages: int


_CARD_CLASS = 'class="SearchResultCard"'
_ID_RE = re.compile(r'data-jobad-id="(\d+)"')
_TITLE_RE = re.compile(r'SearchResultCard__titleLink"\s*>(.*?)</a>', re.S)
_FOOTER_ITEM_RE = re.compile(r'class="SearchResultCard__footerItem"\s*>(.*?)</li>', re.S)
_TAG_RE = re.compile(r'class="Tag[^"]*"\s*>(.*?)</span>', re.S)
_TAG_MARKUP_RE = re.compile(r"<[^<>]+>")
# What jobs.cz shows for a search that found nothing (checked against the live site):
# "Nenašli jsme <strong><span class="text--warning">žádné nabídky</span></strong> práce ..."
_NO_RESULTS_RE = re.compile(r"Nenašli\s+jsme\b.{0,200}?žádné\s+nabídky", re.S)
# Shown on the last page jobs.cz redirects to when asked for a page past it.
_OVERFLOW_MARKER = 'data-test="page-overflow-description"'
_PAGINATION_START = '<ul class="Pagination"'
# "Aktuální stránka, stránka 2", "Přejít na stránku 3"
_CURRENT_PAGE_RE = re.compile(r'aria-label="Aktuální stránka, stránka (\d+)"')
_PAGE_LABEL_RE = re.compile(r'aria-label="[^"<>]*?\bstránk[ua]\s+(\d+)"')
# Cards per search page. One page of results comes without pagination; a full page without
# one is not trusted to be the last.
PAGE_SIZE = 30

log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class Card:
    id: str
    title: str
    company: str
    location: str
    tags: str


def _text(fragment: str) -> str:
    return " ".join(html.unescape(_TAG_MARKUP_RE.sub(" ", fragment)).split())


@dataclass(frozen=True, slots=True)
class SearchPage:
    cards: tuple[Card, ...]
    # from the pagination; both None when the page has none (a single page of results)
    current_page: int | None
    last_linked_page: int | None
    no_results: bool
    past_the_end: bool


def parse_search_page(page: str) -> SearchPage:
    bodies = element_bodies(page, "article", lambda opening: _CARD_CLASS in opening)
    cards = (_card(body) for body in bodies)
    current, last = _pagination(page)
    return SearchPage(
        cards=tuple(card for card in cards if card is not None),
        current_page=current,
        last_linked_page=last,
        no_results=_NO_RESULTS_RE.search(page) is not None,
        past_the_end=_OVERFLOW_MARKER in page,
    )


def _pagination(page: str) -> tuple[int | None, int | None]:
    start = page.find(_PAGINATION_START)
    if start < 0:
        return None, None
    end = page.find("</ul>", start)
    block = page[start : end if end >= 0 else len(page)]
    current = _CURRENT_PAGE_RE.search(block)
    linked = [int(number) for number in _PAGE_LABEL_RE.findall(block)]
    if current is None:
        return None, None
    return int(current.group(1)), max(linked)


def search_batch(
    source: str, page: SearchPage, requested: int, served: int
) -> Result[Batch[Card], ParseFailed]:
    """jobs.cz never serves an empty page past the last one: it redirects to the last page.
    So the end is a page that shows it is the last, or a page without cards that says the
    search found nothing. Anything else without cards (a bot check, changed markup) must not
    end a listing as complete; on the first page it fails the crawl, so the source shows up
    as failing instead of empty."""
    if page.past_the_end or served != requested or page.current_page not in (None, requested):
        log.warning("%s: page %d sent back page %d, listing incomplete", source, requested, served)
        return Ok(Batch((), last=True, complete=False))
    if not page.cards:
        if page.no_results:
            return Ok(Batch((), last=True))
        reason = f"search page {requested} shows neither job cards nor a no-results notice"
        if requested == 1:
            return Err(ParseFailed(source, reason))
        log.warning("%s: %s, listing incomplete", source, reason)
        return Ok(Batch((), last=True, complete=False))
    if page.current_page is not None and page.last_linked_page is not None:
        return Ok(Batch(page.cards, last=page.current_page >= page.last_linked_page))
    return Ok(Batch(page.cards, last=requested == 1 and len(page.cards) < PAGE_SIZE))


def _card(fragment: str) -> Card | None:
    ad_id = _ID_RE.search(fragment)
    title = _TITLE_RE.search(fragment)
    if not (ad_id and title):
        return None
    footer = [_text(item) for item in _FOOTER_ITEM_RE.findall(fragment)]
    return Card(
        id=ad_id.group(1),
        title=_text(title.group(1)),
        company=footer[0] if footer else "",
        location=footer[1] if len(footer) > 1 else "",
        tags=", ".join(_text(t) for t in _TAG_RE.findall(fragment)),
    )


class _RichTextExtractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=False)
        self.depth = 0
        self.parts: list[str] = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if self.depth:
            self.depth += 1
            self.parts.append(self.get_starttag_text() or "")
        elif ("data-test", "jd-body-richtext") in attrs:
            self.depth = 1

    def handle_endtag(self, tag: str) -> None:
        if not self.depth:
            return
        self.depth -= 1
        if self.depth:
            self.parts.append(f"</{tag}>")

    def handle_data(self, data: str) -> None:
        if self.depth:
            self.parts.append(data)

    def handle_entityref(self, name: str) -> None:
        if self.depth:
            self.parts.append(f"&{name};")

    def handle_charref(self, name: str) -> None:
        if self.depth:
            self.parts.append(f"&#{name};")


def parse_detail_page(page: str) -> str | None:
    extractor = _RichTextExtractor()
    extractor.feed(page)
    return "".join(extractor.parts).strip() or None


def card_description(card: Card) -> str:
    return f"<p>{html.escape(card.title)}</p><p>{html.escape(card.tags)}</p>"


class JobsCzAdapter:
    def __init__(self, http: HttpClient, settings: JobsCzSettings) -> None:
        self._http = http
        self._settings = settings

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        cards = await self._cards(source)
        if not cards:
            return cards
        wanted = [card for card in cards.value.items if wants_location(source, card.location)]
        postings = await collect_each(wanted, lambda card: self._posting(source, card))
        if not postings:
            return postings
        complete = cards.value.complete and postings.value.complete
        return Ok(Listing(postings.value.items, complete=complete))

    async def _cards(self, source: Source) -> Result[Collected[Card], CrawlError]:
        max_pages = source.settings.max_pages or self._settings.default_max_pages
        return await collect_pages(lambda number: self._search_page(source, number + 1), max_pages)

    async def _search_page(
        self, source: Source, page_no: int
    ) -> Result[Batch[Card], FetchError | ParseFailed]:
        locality = f"{source.settings.locality.strip('/')}/" if source.settings.locality else ""
        params: Params = {"q[]": source.settings.search_text or "", "page": page_no}
        page = await self._http.get_page(f"{self._settings.base_url}/prace/{locality}", params)
        if not page:
            return page
        found = parse_search_page(page.value.text)
        return search_batch(source.key, found, page_no, _page_number(page.value.url))

    async def _posting(
        self, source: Source, card: Card
    ) -> Result[Posting, FetchError | ParseFailed]:
        """An ad hosted on the employer's own site keeps the card text as its description;
        that site is never requested. An ad on the board whose page has no description (a bot
        check, changed markup) fails like a failed fetch, so a title-only stub never replaces
        the description downstream."""
        base_url = self._settings.base_url
        detail_url = f"{base_url}/rpd/{card.id}/"
        page = await self._http.get_page(detail_url, follow=lambda url: _on_board(url, base_url))
        if not page:
            return page
        if not _on_board(page.value.url, base_url):
            return Ok(_posting(card, detail_url, card_description(card)))
        description = parse_detail_page(page.value.text)
        if description is None:
            return Err(ParseFailed(source.key, f"{detail_url} has no jd-body-richtext block"))
        return Ok(_posting(card, page.value.url.split("?")[0], description))


def _posting(card: Card, url: str, description_html: str) -> Posting:
    return Posting(
        external_id=card.id,
        url=url,
        title=card.title,
        company=card.company or "unknown",
        location=card.location or None,
        description_html=description_html,
    )


def _page_number(url: str) -> int:
    """The page a (redirected) search URL shows; jobs.cz leaves `page` out for the first."""
    values = parse_qs(urlsplit(url).query).get("page", [])
    return int(values[0]) if values and values[0].isdigit() else 1


def _on_board(url: str, base_url: str) -> bool:
    return urlsplit(url).netloc == urlsplit(base_url).netloc
