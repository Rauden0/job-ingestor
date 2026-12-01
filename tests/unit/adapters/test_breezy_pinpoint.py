from collections.abc import Callable
from typing import cast

import httpx

from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.breezy import parse_breezy
from job_ingestor.infrastructure.adapters.pinpoint import parse_pinpoint
from tests.unit.adapters.fixtures import fixture, json_fixture
from tests.unit.adapters.support import listing_of, make_source, seeded_adapter

BREEZY = [
    {
        "id": "abc",
        "name": "QA Engineer",
        "url": "https://acme.breezy.hr/p/abc-qa",
        "location": {"name": "Prague, CZ", "is_remote": True},
    },
    {"id": "def", "name": "Driver", "url": "https://acme.breezy.hr/p/def", "location": None},
]

PINPOINT = {
    "data": [
        {
            "id": 7,
            "title": "Data Engineer",
            "url": "https://acme.pinpointhq.com/postings/7",
            "description": "<p>Spark</p>",
            "location": {"name": "Brno", "city": "Brno"},
            "workplace_type": "remote",
        }
    ]
}


def test_parse_breezy_marks_remote() -> None:
    listing = listing_of(parse_breezy(BREEZY, make_source(SourceKind.BREEZY)))
    assert [p.location for p in listing.postings] == ["Prague, CZ (remote)", None]


def test_parse_breezy_names_the_employer() -> None:
    payload = json_fixture("breezy.json")
    [posting] = listing_of(parse_breezy(payload, make_source(SourceKind.BREEZY, "jobs"))).postings
    assert posting.company == "Breezy HR"


def test_parse_breezy_rejects_non_list() -> None:
    assert not parse_breezy({"jobs": []}, make_source(SourceKind.BREEZY))


def test_parse_pinpoint() -> None:
    listing = listing_of(parse_pinpoint(PINPOINT, make_source(SourceKind.PINPOINT)))
    (posting,) = listing.postings
    assert (posting.external_id, posting.location) == ("7", "Brno (remote)")
    assert posting.description_html == "<p>Spark</p>"


def test_parse_pinpoint_appends_responsibilities_skills_and_benefits() -> None:
    """R-28: only `description` was mapped; the other sections were dropped."""
    payload = json_fixture("pinpoint.json")
    [posting] = listing_of(parse_pinpoint(payload, make_source(SourceKind.PINPOINT))).postings
    assert posting.description_html == (
        "<div><!--block-->About the role: shortened for the fixture.</div>\n"
        "<h3>What you&#x27;ll do</h3><ul><li><!--block-->Own design end to end</li></ul>\n"
        "<h3>What you&#x27;ll bring</h3>"
        "<ul><li><!--block-->Design of complex B2B software</li></ul>\n"
        "<h3>What we offer</h3>"
        "<div><!--block-->Here's what you get:</div><ul><li><!--block-->Equity</li></ul>"
    )


def test_parse_pinpoint_names_sections_without_a_header_and_skips_empty_ones() -> None:
    payload = json_fixture("pinpoint.json")
    assert isinstance(payload, dict)
    [job] = payload["data"]
    job = {**job, "key_responsibilities_header": None, "skills_knowledge_expertise": None}
    job = {**job, "benefits": "", "benefits_header": None}
    source = make_source(SourceKind.PINPOINT)
    [posting] = listing_of(parse_pinpoint({"data": [job]}, source)).postings
    assert posting.description_html == (
        "<div><!--block-->About the role: shortened for the fixture.</div>\n"
        "<h3>Key responsibilities</h3><ul><li><!--block-->Own design end to end</li></ul>"
    )


def breezy_board(
    page: str = fixture("breezy_posting.html"),
) -> Callable[[httpx.Request], httpx.Response]:
    """The recorded board: `/json` lists one posting, its page carries the description."""

    def serve(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/json":
            return httpx.Response(200, json=json_fixture("breezy.json"))
        if request.url.path == "/p/e827dcc56072-customer-success-agent":
            return httpx.Response(200, text=page)
        return httpx.Response(404)

    return serve


async def test_breezy_reads_the_description_from_the_posting_page() -> None:
    """R-27: `/json` has no description, so every posting was published with an empty one."""
    listing = listing_of(
        await seeded_adapter(breezy_board(), SourceKind.BREEZY).fetch(
            make_source(SourceKind.BREEZY, "jobs")
        )
    )
    [posting] = listing.postings
    assert posting.description_html == (
        "<h1><span>Customer Success Agent</span></h1><h2><span>Job Summary</span></h2>"
        "<p><span>Shortened for the fixture.</span></p>"
    )
    assert posting.url == "https://jobs.breezy.hr/p/e827dcc56072-customer-success-agent"
    assert listing.complete


async def test_breezy_posting_page_without_a_description_is_left_out() -> None:
    def board(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/json":
            [job] = cast(list[dict[str, object]], json_fixture("breezy.json"))
            other = {**job, "id": "x1", "url": "https://jobs.breezy.hr/p/x1-other"}
            return httpx.Response(200, json=[job, other])
        if request.url.path == "/p/x1-other":
            return httpx.Response(200, text="<html><body>Position closed</body></html>")
        return breezy_board()(request)

    listing = listing_of(
        await seeded_adapter(board, SourceKind.BREEZY).fetch(make_source(SourceKind.BREEZY, "jobs"))
    )
    assert [p.external_id for p in listing.postings] == ["e827dcc56072"]
    assert not listing.complete


async def test_breezy_skips_posting_pages_the_location_filter_drops() -> None:
    requested: list[str] = []

    def board(request: httpx.Request) -> httpx.Response:
        requested.append(request.url.path)
        return breezy_board()(request)

    source = make_source(SourceKind.BREEZY, "jobs", SourceSettings(location_filter="brno"))
    listing = listing_of(await seeded_adapter(board, SourceKind.BREEZY).fetch(source))
    assert listing.postings == ()
    assert listing.complete
    assert requested == ["/json"]
