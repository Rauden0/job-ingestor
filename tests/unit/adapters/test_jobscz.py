import time
from collections.abc import Callable

import httpx
import pytest

from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.result import Err
from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.jobscz import (
    PAGE_SIZE,
    Card,
    JobsCzAdapter,
    parse_detail_page,
    parse_search_page,
)
from tests.unit.adapters.fixtures import fixture
from tests.unit.adapters.support import http_client, listing_of, make_source, seeded_settings

SETTINGS = SourceSettings(
    source_key="jobs.cz", search_text="python", locality="brno", location_filter="brno"
)

JOBSCZ_SETTINGS = seeded_settings(SourceKind.JOBSCZ)


def pagination(current: int, last: int) -> str:
    """The pagination jobs.cz renders for more than one page of results (live markup)."""
    href = "/prace/brno/?q%5B0%5D=python&amp;locality%5Bradius%5D=50"

    def item(link: str) -> str:
        return f'<li class="Pagination__item">{link}</li>'

    items = []
    if current > 1:
        items.append(
            item(
                f'<a class="Button Button--secondary Button--square Pagination__button--previous"'
                f' href="{href}&amp;page={current - 1}"'
                f' aria-label="Přejít na stránku {current - 1}"><svg></svg>'
                f'<span class="accessibility-hidden">Předchozí</span></a>'
            )
        )
    for number in range(1, last + 1):
        if number == current:
            items.append(
                item(
                    f'<a class="Pagination__link Pagination__link--current"'
                    f' href="{href}&amp;page={number}"'
                    f' aria-label="Aktuální stránka, stránka {number}" aria-current="page">'
                    f'<span class="accessibility-hidden">stránka</span> {number} </a>'
                )
            )
        else:
            items.append(
                item(
                    f'<a class="Pagination__link" href="{href}&amp;page={number}"'
                    f' aria-label="Přejít na stránku {number}">{number}</a>'
                )
            )
    if current < last:
        items.append(
            item(
                f'<a class="Button Button--secondary Button--square Pagination__button--next"'
                f' href="{href}&amp;page={current + 1}"'
                f' aria-label="Přejít na stránku {current + 1}"><svg></svg>'
                f'<span class="accessibility-hidden">Následující</span></a>'
            )
        )
    return (
        '<nav role="navigation" aria-label="Navigace stránkování" class="mt-1200 mb-800">'
        f'<ul class="Pagination">{"".join(items)}</ul></nav>'
    )


def results_page(number: int, of: int | None = None, overflow: bool = False) -> str:
    """Fixture cards with ids n001..n003 for page n, plus pagination when `of` is given."""
    cards = fixture("jobscz_search.html").replace(
        'data-jobad-id="200', f'data-jobad-id="{number}00'
    )
    notice = (
        '<div class="Alert Alert--informative"><div>Zadaná stránka už není dostupná.</div></div>'
        '<p data-test="page-overflow-description">Stránku si nemůžete zobrazit</p>'
        if overflow
        else ""
    )
    return notice + cards + (pagination(number, of) if of else "")


def full_page() -> str:
    card = (
        '<article class="SearchResultCard"><h2><a data-jobad-id="{id}"'
        ' class="link-primary SearchResultCard__titleLink">Dev {id}</a></h2>'
        '<ul><li class="SearchResultCard__footerItem">Acme</li>'
        '<li class="SearchResultCard__footerItem">Brno</li></ul></article>'
    )
    return "".join(card.format(id=5000 + n) for n in range(PAGE_SIZE))


BOT_CHECK = "<html><body><h1>Ověření</h1><p>Potvrďte, že nejste robot.</p></body></html>"


def test_parse_search_page_reads_cards() -> None:
    cards = parse_search_page(fixture("jobscz_search.html")).cards
    assert cards[0] == Card(
        "2001", "Python Developer & Data", "Acme s.r.o.", "Brno – Trnitá", "Možnost práce z domova"
    )
    assert [c.id for c in cards] == ["2001", "2002", "2003"]


@pytest.mark.parametrize(
    "chunk",
    ['<article class="SearchResultCard"', '<article class="SearchResultCard">', "<a"],
)
def test_parse_search_page_takes_linear_time_on_unclosed_tags(chunk: str) -> None:
    card = '<article class="SearchResultCard" data-jobad-id="1"><h2 SearchResultCard__titleLink">'
    text = card + chunk * (1_000_000 // len(chunk))
    started = time.perf_counter()
    parse_search_page(text + "</article>")
    parse_search_page(text)
    assert time.perf_counter() - started < 1.0


@pytest.mark.parametrize(
    "chunk", ['<ul class="Pagination"', 'aria-label="stránka ', "Nenašli jsme "]
)
def test_parse_search_page_reads_page_state_in_linear_time(chunk: str) -> None:
    text = chunk * (1_000_000 // len(chunk))
    started = time.perf_counter()
    parse_search_page(text)
    assert time.perf_counter() - started < 1.0


def test_parse_search_page_reads_the_pagination() -> None:
    middle = parse_search_page(results_page(2, of=3))
    last = parse_search_page(results_page(3, of=3))
    single = parse_search_page(fixture("jobscz_search.html"))

    assert (middle.current_page, middle.last_linked_page) == (2, 3)
    assert (last.current_page, last.last_linked_page) == (3, 3)
    assert (single.current_page, single.last_linked_page) == (None, None)


def test_parse_search_page_sees_the_no_results_notice() -> None:
    empty = parse_search_page(fixture("jobscz_no_results.html"))
    assert (empty.cards, empty.no_results) == ((), True)
    assert not parse_search_page(BOT_CHECK).no_results
    assert not parse_search_page(results_page(1, of=2)).no_results


def test_parse_search_page_sees_the_page_overflow_notice() -> None:
    assert parse_search_page(results_page(2, of=2, overflow=True)).past_the_end
    assert not parse_search_page(results_page(2, of=2)).past_the_end


def test_parse_detail_page_returns_only_description() -> None:
    body = parse_detail_page(fixture("jobscz_detail.html"))
    assert body is not None
    assert "<strong>Python</strong>" in body
    assert "&nbsp;" in body
    assert "Benefits" not in body
    assert parse_detail_page("<html></html>") is None


def handler(request: httpx.Request) -> httpx.Response:
    if request.url.path.startswith("/prace/"):
        first = request.url.params["page"] == "1"
        return httpx.Response(200, text=fixture("jobscz_search.html") if first else "<html/>")
    if request.url.path == "/rpd/2001/":
        return httpx.Response(200, text=fixture("jobscz_detail.html"))
    if request.url.path == "/rpd/2003/":
        return httpx.Response(302, headers={"location": "https://career.shop.cz/job?id=2003"})
    return httpx.Response(200, text="<html>employer site</html>")


async def test_jobscz_filters_location_and_falls_back_for_external_sites() -> None:
    source = make_source(SourceKind.JOBSCZ, "python-brno", SETTINGS)
    listing = listing_of(await JobsCzAdapter(http_client(handler), JOBSCZ_SETTINGS).fetch(source))

    assert [p.external_id for p in listing.postings] == ["2001", "2003"]
    board, external = listing.postings
    assert board.company == "Acme s.r.o."
    assert board.url == "https://www.jobs.cz/rpd/2001/"
    assert "FastAPI" in board.description_html
    assert external.url == "https://www.jobs.cz/rpd/2003/"
    assert external.description_html == "<p>Go Dev</p><p></p>"
    assert listing.complete


async def test_jobscz_listing_cut_by_max_pages_is_incomplete() -> None:
    settings = SourceSettings(search_text="python", max_pages=1)
    source = make_source(SourceKind.JOBSCZ, "python", settings)
    pages = {1: results_page(1, of=3)}
    adapter = JobsCzAdapter(http_client(paged(pages)), JOBSCZ_SETTINGS)

    listing = listing_of(await adapter.fetch(source))

    assert not listing.complete


def paged(
    pages: dict[int, str], requested: list[int] | None = None
) -> Callable[[httpx.Request], httpx.Response]:
    """Serves search page n from `pages`; a page it lacks redirects to the last one it has,
    as jobs.cz does past the end. Detail pages all answer with the detail fixture."""

    def serve(request: httpx.Request) -> httpx.Response:
        if not request.url.path.startswith("/prace/"):
            return httpx.Response(200, text=fixture("jobscz_detail.html"))
        number = int(request.url.params.get("page", "1"))
        if requested is not None:
            requested.append(number)
        if number in pages:
            return httpx.Response(200, text=pages[number])
        last = max(pages)
        location = f"https://www.jobs.cz/prace/brno/?q%5B0%5D=python&page={last}"
        return httpx.Response(302, headers={"location": location})

    return serve


ANYWHERE = SourceSettings(source_key="jobs.cz", search_text="python", locality="brno")


async def test_soft_blocked_first_page_fails_the_crawl() -> None:
    adapter = JobsCzAdapter(http_client(paged({1: BOT_CHECK})), JOBSCZ_SETTINGS)

    result = await adapter.fetch(make_source(SourceKind.JOBSCZ, "python-brno", ANYWHERE))

    assert isinstance(result, Err) and isinstance(result.error, ParseFailed)
    assert "neither job cards nor a no-results notice" in result.error.reason


@pytest.mark.parametrize("blocked", [BOT_CHECK, "<html/>", ""])
async def test_soft_blocked_later_page_makes_the_listing_incomplete(blocked: str) -> None:
    """R-15: a page without cards used to end the listing as complete, so job-matcher closed
    every posting on the pages after it."""
    pages = {1: results_page(1, of=3), 2: blocked, 3: results_page(3, of=3)}
    adapter = JobsCzAdapter(http_client(paged(pages)), JOBSCZ_SETTINGS)

    listing = listing_of(await adapter.fetch(make_source(SourceKind.JOBSCZ, "python", ANYWHERE)))

    assert [p.external_id for p in listing.postings] == ["1001", "1002", "1003"]
    assert not listing.complete


async def test_search_without_results_is_a_complete_empty_listing() -> None:
    pages = {1: fixture("jobscz_no_results.html")}
    adapter = JobsCzAdapter(http_client(paged(pages)), JOBSCZ_SETTINGS)

    listing = listing_of(await adapter.fetch(make_source(SourceKind.JOBSCZ, "python", ANYWHERE)))

    assert listing.postings == ()
    assert listing.complete


async def test_last_page_of_the_pagination_completes_the_listing() -> None:
    requested: list[int] = []
    pages = {1: results_page(1, of=2), 2: results_page(2, of=2)}
    adapter = JobsCzAdapter(http_client(paged(pages, requested)), JOBSCZ_SETTINGS)

    listing = listing_of(await adapter.fetch(make_source(SourceKind.JOBSCZ, "python", ANYWHERE)))

    assert [p.external_id for p in listing.postings] == [
        "1001",
        "1002",
        "1003",
        "2001",
        "2002",
        "2003",
    ]
    assert listing.complete
    assert requested == [1, 2]


async def test_single_short_page_without_pagination_is_complete() -> None:
    requested: list[int] = []
    adapter = JobsCzAdapter(http_client(paged({1: results_page(1)}, requested)), JOBSCZ_SETTINGS)

    listing = listing_of(await adapter.fetch(make_source(SourceKind.JOBSCZ, "python", ANYWHERE)))

    assert listing.complete
    assert requested == [1]


async def test_full_page_without_pagination_is_not_taken_for_the_last() -> None:
    requested: list[int] = []
    adapter = JobsCzAdapter(http_client(paged({1: full_page()}, requested)), JOBSCZ_SETTINGS)

    listing = listing_of(await adapter.fetch(make_source(SourceKind.JOBSCZ, "python", ANYWHERE)))

    assert len(listing.postings) == PAGE_SIZE
    assert not listing.complete
    assert requested == [1, 2, 1]  # page 2 does not exist: jobs.cz redirects to page 1


@pytest.mark.parametrize("overflow_notice", [True, False])
async def test_page_redirected_back_to_an_earlier_one_makes_the_listing_incomplete(
    overflow_notice: bool,
) -> None:
    """The result set shrank between two page requests: page 2 no longer exists and jobs.cz
    sends page 1 again; a posting may have moved onto a page already read."""
    pages = {1: results_page(1, of=2, overflow=overflow_notice)}
    first_read = {1: results_page(1, of=2)}
    served: list[int] = []

    def shrinking(request: httpx.Request) -> httpx.Response:
        number = int(request.url.params.get("page", "1"))
        if request.url.path.startswith("/prace/") and number == 1 and not served:
            served.append(number)
            return httpx.Response(200, text=first_read[1])
        return paged(pages)(request)

    adapter = JobsCzAdapter(http_client(shrinking), JOBSCZ_SETTINGS)

    listing = listing_of(await adapter.fetch(make_source(SourceKind.JOBSCZ, "python", ANYWHERE)))

    assert [p.external_id for p in listing.postings] == ["1001", "1002", "1003"]
    assert not listing.complete


async def test_jobscz_card_whose_detail_fails_is_left_out_and_listing_incomplete() -> None:
    def failing(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rpd/2003/":
            return httpx.Response(503)
        return handler(request)

    source = make_source(SourceKind.JOBSCZ, "python-brno", SETTINGS)
    listing = listing_of(await JobsCzAdapter(http_client(failing), JOBSCZ_SETTINGS).fetch(source))

    assert [p.external_id for p in listing.postings] == ["2001"]
    assert not listing.complete


@pytest.mark.parametrize("page", [BOT_CHECK, "<html><body>Změněné značky</body></html>"])
async def test_jobscz_board_detail_without_description_is_left_out_and_listing_incomplete(
    page: str,
) -> None:
    """JI-DEV-05: a 200 board page without the rich-text block used to publish the card text,
    overwriting the posting's description downstream."""

    def stubbed(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rpd/2001/":
            return httpx.Response(200, text=page)
        return handler(request)

    source = make_source(SourceKind.JOBSCZ, "python-brno", SETTINGS)
    listing = listing_of(await JobsCzAdapter(http_client(stubbed), JOBSCZ_SETTINGS).fetch(source))

    assert [p.external_id for p in listing.postings] == ["2003"]
    assert not listing.complete


async def test_jobscz_never_requests_an_employer_site() -> None:
    requested: list[str] = []

    def recording(request: httpx.Request) -> httpx.Response:
        requested.append(request.url.host)
        return handler(request)

    source = make_source(SourceKind.JOBSCZ, "python-brno", SETTINGS)
    listing = listing_of(await JobsCzAdapter(http_client(recording), JOBSCZ_SETTINGS).fetch(source))

    assert set(requested) == {"www.jobs.cz"}
    assert [p.external_id for p in listing.postings] == ["2001", "2003"]
    assert listing.postings[1].url == "https://www.jobs.cz/rpd/2003/"
    assert listing.postings[1].description_html == "<p>Go Dev</p><p></p>"
    assert listing.complete


async def test_jobscz_follows_a_detail_redirect_that_stays_on_the_board() -> None:
    def moved(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/rpd/2001/":
            return httpx.Response(301, headers={"location": "/rpd/2001/moved?searchId=1"})
        if request.url.path == "/rpd/2001/moved":
            return httpx.Response(200, text=fixture("jobscz_detail.html"))
        return handler(request)

    source = make_source(SourceKind.JOBSCZ, "python-brno", SETTINGS)
    listing = listing_of(await JobsCzAdapter(http_client(moved), JOBSCZ_SETTINGS).fetch(source))

    board = listing.postings[0]
    assert board.url == "https://www.jobs.cz/rpd/2001/moved"
    assert "FastAPI" in board.description_html
    assert listing.complete
