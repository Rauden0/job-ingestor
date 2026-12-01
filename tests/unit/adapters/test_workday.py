import json
from collections.abc import Callable

import httpx
import pytest

from job_ingestor.domain.errors import RateLimited
from job_ingestor.domain.posting import filter_by_location
from job_ingestor.domain.result import Err
from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.workday import (
    WorkdayAdapter,
    WorkdaySummary,
    parse_workday_detail,
)
from tests.unit.adapters.support import http_client, listing_of, make_source, seeded_settings

SETTINGS = SourceSettings(host="nxp.wd3.myworkdayjobs.com", site="careers", location_filter="brno")


def summary(n: int, location: str | None = "Brno") -> dict[str, str]:
    return {"externalPath": f"/job/{n}"} | ({"locationsText": location} if location else {})


def detail(n: int, location: str = "Brno", *additional: str) -> dict[str, object]:
    return {
        "jobPostingInfo": {
            "title": f"Engineer {n}",
            "jobReqId": f"R{n}",
            "location": location,
            "additionalLocations": list(additional),
            "jobDescription": "<p>x</p>",
        }
    }


def workday_handler(
    pages: list[list[dict[str, str]]], total: int
) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            offset = json.loads(request.content)["offset"]
            page = pages[offset // 20] if offset // 20 < len(pages) else []
            return httpx.Response(
                200, json={"total": total if offset == 0 else 0, "jobPostings": page}
            )
        number = int(request.url.path.rsplit("/", 1)[1])
        return httpx.Response(200, json=detail(number))

    return handler


def adapter(pages: list[list[dict[str, str]]], total: int) -> WorkdayAdapter:
    return WorkdayAdapter(
        http_client(workday_handler(pages, total)), seeded_settings(SourceKind.WORKDAY)
    )


async def test_workday_pages_until_total_and_filters_before_detail() -> None:
    pages = [[summary(n) for n in range(20)], [summary(20), summary(21, "Berlin")]]
    result = await adapter(pages, total=22).fetch(make_source(SourceKind.WORKDAY, "nxp", SETTINGS))
    listing = listing_of(result)
    assert len(listing.postings) == 21
    assert listing.postings[0].external_id == "R0"
    assert listing.complete


async def test_workday_listing_capped_by_max_pages_is_incomplete() -> None:
    settings = SourceSettings(host="nxp.wd3.myworkdayjobs.com", site="careers", max_pages=1)
    pages = [[summary(n) for n in range(20)], [summary(20)]]
    result = await adapter(pages, total=21).fetch(make_source(SourceKind.WORKDAY, "nxp", settings))
    listing = listing_of(result)
    assert len(listing.postings) == 20
    assert not listing.complete


async def test_workday_stops_detail_requests_at_the_first_429() -> None:
    details: list[str] = []
    listing = workday_handler([[summary(n) for n in range(5)]], total=5)

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return listing(request)
        details.append(request.url.path)
        if request.url.path.endswith("/job/1"):
            return httpx.Response(429, headers={"retry-after": "30"})
        return listing(request)

    settings = SourceSettings(host="nxp.wd3.myworkdayjobs.com", site="careers")
    client = WorkdayAdapter(http_client(handler), seeded_settings(SourceKind.WORKDAY))
    result = await client.fetch(make_source(SourceKind.WORKDAY, "nxp", settings))

    assert isinstance(result, Err)
    assert isinstance(result.error, RateLimited)
    assert result.error.retry_after_s == 30.0
    assert len(details) == 2


async def test_workday_without_a_total_pages_until_a_short_page() -> None:
    pages = [[summary(n) for n in range(20)], [summary(n) for n in range(20, 25)]]
    result = await adapter(pages, total=0).fetch(make_source(SourceKind.WORKDAY, "nxp", SETTINGS))
    listing = listing_of(result)
    assert len(listing.postings) == 25
    assert listing.complete


async def test_workday_without_a_total_cut_by_max_pages_is_incomplete() -> None:
    settings = SourceSettings(host="nxp.wd3.myworkdayjobs.com", site="careers", max_pages=1)
    pages = [[summary(n) for n in range(20)], [summary(20)]]
    result = await adapter(pages, total=0).fetch(make_source(SourceKind.WORKDAY, "nxp", settings))
    listing = listing_of(result)
    assert len(listing.postings) == 20
    assert not listing.complete


MULTI_LOCATION_DETAILS = {
    1: detail(1, "Eindhoven", "Brno - Tech Park Brno - B", "Remote Czech Republic"),
    2: detail(2, "Eindhoven", "Munich"),
    3: detail(3, "Brno"),
    4: detail(4, "Berlin"),
}


def multi_location_handler(
    summaries: list[dict[str, str]], details: list[str]
) -> Callable[[httpx.Request], httpx.Response]:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "POST":
            return httpx.Response(200, json={"total": len(summaries), "jobPostings": summaries})
        details.append(request.url.path)
        number = int(request.url.path.rsplit("/", 1)[1])
        return httpx.Response(200, json=MULTI_LOCATION_DETAILS[number])

    return handler


@pytest.mark.parametrize("count", ["2 Locations", "3 Standorte", "Počet míst: 2"])
async def test_multi_location_posting_matching_a_secondary_location_is_kept(count: str) -> None:
    """R-22: the filter ran on the summary's "2 Locations" and dropped every such posting.
    Workday writes the count in the board's language, so any count gets its detail."""
    details: list[str] = []
    summaries = [summary(1, count), summary(2, count), summary(3), summary(4, "Berlin")]
    client = WorkdayAdapter(
        http_client(multi_location_handler(summaries, details)), seeded_settings(SourceKind.WORKDAY)
    )

    listing = listing_of(await client.fetch(make_source(SourceKind.WORKDAY, "nxp", SETTINGS)))

    assert details == [
        "/wday/cxs/nxp/careers/job/1",
        "/wday/cxs/nxp/careers/job/2",
        "/wday/cxs/nxp/careers/job/3",
    ]
    kept = filter_by_location(listing.postings, SETTINGS.location_filter)
    assert [p.external_id for p in kept] == ["R1", "R3"]
    assert kept[0].location == "Eindhoven; Brno - Tech Park Brno - B; Remote Czech Republic"


async def test_summary_without_a_location_gets_its_detail() -> None:
    details: list[str] = []
    client = WorkdayAdapter(
        http_client(multi_location_handler([summary(3, None)], details)),
        seeded_settings(SourceKind.WORKDAY),
    )

    listing = listing_of(await client.fetch(make_source(SourceKind.WORKDAY, "nxp", SETTINGS)))

    assert [p.location for p in listing.postings] == ["Brno"]


def test_single_location_posting_keeps_its_location() -> None:
    page = {"jobPostingInfo": {"title": "x", "location": "Brno", "additionalLocations": []}}
    source = make_source(SourceKind.WORKDAY, "nxp", SETTINGS)
    posting = parse_workday_detail(
        page,
        WorkdaySummary(externalPath="/job/1", locationsText="Brno"),
        source,
        seeded_settings(SourceKind.WORKDAY),
    )
    assert posting and posting.value.location == "Brno"
