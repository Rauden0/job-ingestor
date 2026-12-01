from collections.abc import Callable

import httpx

from job_ingestor.domain.errors import RateLimited
from job_ingestor.domain.result import Err
from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.bamboohr import BambooHrAdapter, parse_bamboo_list
from tests.unit.adapters.support import http_client, listing_of, make_source, seeded_settings

LIST = {
    "meta": {"totalCount": 2},
    "result": [
        {
            "id": "55",
            "jobOpeningName": "Backend Developer",
            "location": {"city": "Praha", "state": None},
            "atsLocation": {"country": "Czech Republic", "city": "Praha"},
            "isRemote": None,
        },
        {
            "id": "56",
            "jobOpeningName": "Sales Manager",
            "location": {"city": "Berlin"},
            "isRemote": True,
        },
    ],
}

DETAIL = {
    "result": {
        "jobOpening": {
            "description": "<p>Python</p>",
            "jobOpeningShareUrl": "https://acme.bamboohr.com/careers/55",
        }
    }
}


def test_parse_list_filters_by_location() -> None:
    source = make_source(SourceKind.BAMBOOHR, settings=SourceSettings(location_filter="praha"))
    openings = parse_bamboo_list(LIST, source)
    assert openings and [o.title for o in openings.value] == ["Backend Developer"]


def _handler(second_detail: httpx.Response) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/careers/list":
            return httpx.Response(200, json=LIST)
        if request.url.path == "/careers/55/detail":
            return httpx.Response(200, json=DETAIL)
        return second_detail

    return handler


async def test_fetch_reads_detail_for_each_opening() -> None:
    second = httpx.Response(200, json={"result": {"jobOpening": {"description": "<p>S</p>"}}})
    adapter = BambooHrAdapter(http_client(_handler(second)), seeded_settings(SourceKind.BAMBOOHR))
    listing = listing_of(await adapter.fetch(make_source(SourceKind.BAMBOOHR)))

    first, other = listing.postings
    assert first.description_html == "<p>Python</p>"
    assert first.location == "Praha, Czech Republic"
    assert other.description_html == "<p>S</p>"
    assert other.location == "Berlin (remote)"
    assert other.url == "https://acme.bamboohr.com/careers/56"
    assert listing.complete


async def test_opening_whose_detail_fails_is_left_out_and_listing_incomplete() -> None:
    adapter = BambooHrAdapter(
        http_client(_handler(httpx.Response(500))), seeded_settings(SourceKind.BAMBOOHR)
    )
    listing = listing_of(await adapter.fetch(make_source(SourceKind.BAMBOOHR)))

    assert [p.external_id for p in listing.postings] == ["55"]
    assert not listing.complete


async def test_rate_limited_detail_fails_the_crawl() -> None:
    adapter = BambooHrAdapter(
        http_client(_handler(httpx.Response(429, headers={"retry-after": "30"}))),
        seeded_settings(SourceKind.BAMBOOHR),
    )
    result = await adapter.fetch(make_source(SourceKind.BAMBOOHR))
    assert isinstance(result, Err)
    assert isinstance(result.error, RateLimited)
