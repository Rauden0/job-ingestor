import time
from collections.abc import Callable
from typing import Any, cast

import httpx
import pytest

from job_ingestor.domain.errors import FetchFailed, ParseFailed
from job_ingestor.domain.posting import Listing
from job_ingestor.domain.result import Err, Result
from job_ingestor.domain.source import Source, SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.arbeitnow import ArbeitnowAdapter
from job_ingestor.infrastructure.adapters.jsonld import JsonLdAdapter, extract_job_postings
from job_ingestor.infrastructure.adapters.remoteok import parse_remoteok
from job_ingestor.infrastructure.adapters.remotive import parse_remotive
from job_ingestor.infrastructure.adapters.rss import parse_feed
from job_ingestor.infrastructure.http import Page
from tests.unit.adapters.fixtures import fixture, json_fixture
from tests.unit.adapters.support import http_client, listing_of, make_source, seeded_settings


def test_parse_remotive_uses_employer_as_company() -> None:
    payload = json_fixture("remotive.json")
    postings = listing_of(parse_remotive(payload, make_source(SourceKind.REMOTIVE))).postings
    assert [(p.external_id, p.company, p.location) for p in postings] == [
        ("2091179", "Steward Web Development", "Americas, LATAM, Canada, USA timezones (remote)"),
        ("2069746", "Mitre Media", "USA, Canada, USA timezones (remote)"),
    ]


def test_parse_remoteok_skips_legal_notice() -> None:
    payload = json_fixture("remoteok.json")
    postings = listing_of(parse_remoteok(payload, make_source(SourceKind.REMOTEOK))).postings
    assert [(p.external_id, p.company, p.location) for p in postings] == [
        ("1138346", "Tomra", "UK Only (remote)"),
        ("1138345", "Tomra", "UK Only (remote)"),
    ]


def test_parse_remoteok_reads_worldwide_for_a_missing_location() -> None:
    [_, job, *_] = cast(list[dict[str, object]], json_fixture("remoteok.json"))
    payload = [{**job, "location": ""}]
    [posting] = listing_of(parse_remoteok(payload, make_source(SourceKind.REMOTEOK))).postings
    assert posting.location == "Worldwide (remote)"


@pytest.mark.parametrize(
    ("parse", "kind", "payload"),
    [
        (parse_remoteok, SourceKind.REMOTEOK, json_fixture("remoteok.json")),
        (parse_remotive, SourceKind.REMOTIVE, json_fixture("remotive.json")),
        (parse_feed, SourceKind.RSS, fixture("feed.xml")),
    ],
)
def test_windowed_feeds_are_never_complete(
    parse: Callable[[Any, Source], Result[Listing, ParseFailed]], kind: SourceKind, payload: object
) -> None:
    """R-17: these feeds show only the newest jobs (Remote OK 100, Remotive 15 in November
    2026, an RSS feed its last items); a posting that dropped out of the window is not gone."""
    listing = listing_of(parse(payload, make_source(kind)))
    assert listing.postings
    assert not listing.complete


def test_parse_remoteok_rejects_non_list() -> None:
    result = parse_remoteok({"x": 1}, make_source(SourceKind.REMOTEOK))
    assert isinstance(result, Err)
    assert isinstance(result.error, ParseFailed)


def arbeitnow_job(slug: str) -> dict[str, object]:
    return {
        "slug": slug,
        "company_name": "Gmbh",
        "title": "Dev",
        "url": f"https://www.arbeitnow.com/jobs/{slug}",
        "location": "Berlin",
        "remote": True,
    }


async def test_arbeitnow_follows_pages_until_no_next_link() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        page = int(request.url.params["page"])
        links = {"next": "https://x?page=2"} if page == 1 else {"next": None}
        return httpx.Response(200, json={"data": [arbeitnow_job(f"j{page}")], "links": links})

    listing = listing_of(
        await ArbeitnowAdapter(http_client(handler), seeded_settings(SourceKind.ARBEITNOW)).fetch(
            make_source(SourceKind.ARBEITNOW)
        )
    )
    assert [p.external_id for p in listing.postings] == ["j1", "j2"]
    assert listing.postings[0].location == "Berlin (remote)"
    assert listing.complete


def test_parse_feed_reads_rss_items_with_content() -> None:
    listing = listing_of(parse_feed(fixture("feed.xml"), make_source(SourceKind.RSS, "acme")))
    [posting] = listing.postings
    assert posting.external_id == "job-1"
    assert posting.description_html == "<p>Full text</p>"


def test_parse_feed_reads_atom_entries() -> None:
    atom = """<feed xmlns="http://www.w3.org/2005/Atom">
        <entry><id>urn:1</id><title>Ops</title><link href="https://a.cz/1"/>
        <summary>s</summary></entry></feed>"""
    [posting] = listing_of(parse_feed(atom, make_source(SourceKind.RSS))).postings
    assert (posting.external_id, posting.url, posting.description_html) == (
        "urn:1",
        "https://a.cz/1",
        "s",
    )


def test_extract_job_postings_reads_graph_and_locations() -> None:
    page = Page("https://acme.cz/careers", fixture("career_page.html"))
    [posting] = extract_job_postings(page, "acme")
    assert posting.external_id == "RS-1"
    assert posting.company == "Acme Labs"
    assert posting.location == "Brno, CZ; Vienna, AT (remote)"
    assert posting.url == "https://acme.cz/jobs/rs-1"


def test_extract_job_postings_accepts_tag_variants() -> None:
    block = '{"@type": "JobPosting", "title": "Dev", "url": "https://acme.cz/j/1"}'
    text = (
        f"<SCRIPT TYPE='application/ld+json'>{block}</SCRIPT>"
        '<script>var x = "<script type=application/ld+json>";</script>'
        f"<script type=application/ld+json data-x='1'>{block.replace('/1', '/2')}</script >"
    )
    postings = extract_job_postings(Page("https://acme.cz", text), "acme")
    assert [p.url for p in postings] == ["https://acme.cz/j/1", "https://acme.cz/j/2"]


def test_extract_job_postings_skips_too_deeply_nested_blocks() -> None:
    text = f'<script type="application/ld+json">{"[" * 200_000}</script>'
    assert extract_job_postings(Page("https://acme.cz", text), "acme") == ()


@pytest.mark.parametrize(
    "chunk",
    ["<script ", '<script type="application/ld+json">', '<script type="application/ld+json">x<'],
)
def test_extract_job_postings_takes_linear_time_on_unclosed_tags(chunk: str) -> None:
    text = chunk * (1_000_000 // len(chunk))
    started = time.perf_counter()
    assert extract_job_postings(Page("https://acme.cz", text), "acme") == ()
    assert time.perf_counter() - started < 1.0


async def test_jsonld_adapter_marks_partial_failure_incomplete() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/careers":
            return httpx.Response(200, text=fixture("career_page.html"))
        return httpx.Response(500)

    settings = SourceSettings(page_urls=("https://acme.cz/careers", "https://acme.cz/other"))
    adapter = JsonLdAdapter(http_client(handler))
    listing = listing_of(await adapter.fetch(make_source(SourceKind.JSONLD, "acme", settings)))
    assert len(listing.postings) == 1
    assert not listing.complete


async def test_jsonld_adapter_fails_when_every_page_fails() -> None:
    settings = SourceSettings(page_urls=("https://acme.cz/a",))
    adapter = JsonLdAdapter(http_client(lambda r: httpx.Response(500, text="")))
    result = await adapter.fetch(make_source(SourceKind.JSONLD, "acme", settings))
    assert result == Err(FetchFailed("https://acme.cz/a", 500, ""))


def test_extract_job_postings_falls_back_to_the_url_for_an_empty_identifier() -> None:
    blocks = "".join(
        '<script type="application/ld+json">'
        f'{{"@type": "JobPosting", "url": "https://acme.cz/j/{n}", "identifier": {ident}}}'
        "</script>"
        for n, ident in ((1, '{"value": null}'), (2, "null"), (3, '{"value": 7}'))
    )
    postings = extract_job_postings(Page("https://acme.cz", blocks), "acme")
    assert [p.external_id for p in postings] == ["https://acme.cz/j/1", "https://acme.cz/j/2", "7"]


def test_parse_remoteok_skips_jobs_without_an_id() -> None:
    job = {"url": "https://remoteok.com/1", "position": "SRE", "company": "Ops"}
    payload = [{**job, "id": None}, job, {**job, "id": 5}]
    postings = listing_of(parse_remoteok(payload, make_source(SourceKind.REMOTEOK))).postings
    assert [p.external_id for p in postings] == ["5"]
