import httpx
import pytest

from job_ingestor.domain.errors import FetchFailed, ParseFailed
from job_ingestor.domain.posting import Posting, location_matches
from job_ingestor.domain.result import Err
from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.ashby import parse_ashby
from job_ingestor.infrastructure.adapters.greenhouse import parse_greenhouse
from job_ingestor.infrastructure.adapters.lever import parse_lever
from tests.unit.adapters.fixtures import json_fixture
from tests.unit.adapters.support import listing_of, make_source, seeded_adapter


def test_parse_greenhouse_unescapes_content_and_names_the_employer() -> None:
    payload = json_fixture("greenhouse.json")
    listing = listing_of(parse_greenhouse(payload, make_source(SourceKind.GREENHOUSE, "jamf")))
    assert listing.complete
    assert listing.postings[0] == Posting(
        "6135046004",
        "https://www.jamf.com/about/careers/jobs/?gh_jid=6135046004&gh_jid=6135046004",
        "Senior Software Engineer (Swift)",
        "Jamf",
        "Brno, Czechia",
        "<p>Senior Software Engineer (Swift): shortened for the fixture.</p>",
    )


def test_parse_greenhouse_without_a_company_name_falls_back_to_the_slug() -> None:
    payload = json_fixture("greenhouse.json")
    assert isinstance(payload, dict)
    jobs = [{**job, "company_name": None} for job in payload["jobs"]]
    source = make_source(SourceKind.GREENHOUSE, "jamf")
    listing = listing_of(parse_greenhouse({**payload, "jobs": jobs}, source))
    assert {p.company for p in listing.postings} == {"jamf"}


def test_parse_greenhouse_reports_missing_fields() -> None:
    result = parse_greenhouse({"jobs": [{"title": "x"}]}, make_source(SourceKind.GREENHOUSE))
    assert isinstance(result, Err)
    assert isinstance(result.error, ParseFailed)


def test_parse_lever_joins_lists_and_marks_remote() -> None:
    payload = [
        {
            "id": "abc",
            "text": "Backend Engineer",
            "hostedUrl": "https://jobs.lever.co/acme/abc",
            "categories": {"location": "Europe"},
            "workplaceType": "remote",
            "description": "<p>About</p>",
            "lists": [{"text": "Requirements", "content": "<li>Python</li>"}],
            "additional": "<p>Benefits</p>",
        }
    ]
    [posting] = listing_of(parse_lever(payload, make_source(SourceKind.LEVER))).postings
    assert posting.location == "Europe (remote)"
    assert posting.description_html == (
        "<p>About</p>\n<h3>Requirements</h3><ul><li>Python</li></ul>\n<p>Benefits</p>"
    )


def test_parse_ashby_marks_remote_location() -> None:
    payload = {
        "jobs": [
            {
                "id": "j1",
                "title": "Data Engineer",
                "jobUrl": "https://jobs.ashbyhq.com/acme/j1",
                "location": "Prague",
                "isRemote": True,
                "descriptionHtml": "<p>Data</p>",
            }
        ]
    }
    [posting] = listing_of(parse_ashby(payload, make_source(SourceKind.ASHBY))).postings
    assert posting.location == "Prague (remote)"


def test_parse_ashby_labels_hybrid_jobs_hybrid_not_remote() -> None:
    """R-24: Ashby sets `isRemote` for hybrid jobs too; `workplaceType` tells them apart."""
    listing = listing_of(parse_ashby(json_fixture("ashby.json"), make_source(SourceKind.ASHBY)))
    hybrid, onsite = listing.postings
    assert hybrid.location is not None and hybrid.location.endswith("(hybrid)")
    assert onsite.location == "Prague"


def test_parse_lever_labels_hybrid_jobs_hybrid() -> None:
    listing = listing_of(parse_lever(json_fixture("lever.json"), make_source(SourceKind.LEVER)))
    hybrid, remote = listing.postings
    assert hybrid.location is not None and hybrid.location.endswith("(hybrid)")
    assert remote.location is not None and remote.location.endswith("(remote)")


def test_parse_ashby_lists_secondary_locations_for_the_location_filter() -> None:
    """R-25: a posting based in Prague with Brno as a secondary office was filtered out."""
    listing = listing_of(parse_ashby(json_fixture("ashby.json"), make_source(SourceKind.ASHBY)))
    assert [p.location for p in listing.postings] == ["Prague; Brno; Ostrava (hybrid)", "Prague"]
    assert location_matches(listing.postings[0].location, "brno")


def test_parse_ashby_accepts_null_secondary_locations() -> None:
    payload = json_fixture("ashby.json")
    assert isinstance(payload, dict)
    jobs = [{**job, "secondaryLocations": None} for job in payload["jobs"]]
    listing = listing_of(parse_ashby({**payload, "jobs": jobs}, make_source(SourceKind.ASHBY)))
    assert [p.location for p in listing.postings] == ["Prague (hybrid)", "Prague"]
    assert listing.complete


def test_parse_lever_lists_all_locations_for_the_location_filter() -> None:
    listing = listing_of(parse_lever(json_fixture("lever.json"), make_source(SourceKind.LEVER)))
    assert [p.location for p in listing.postings] == [
        "Stockholm; London (hybrid)",
        "New York, NY; San Francisco, CA (remote)",
    ]
    assert location_matches(listing.postings[0].location, "london")


async def test_ashby_adapter_passes_http_errors_through() -> None:
    adapter = seeded_adapter(lambda r: httpx.Response(503, text="down"), SourceKind.ASHBY)
    result = await adapter.fetch(make_source(SourceKind.ASHBY))
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert result.error.status == 503


def test_ashby_accepts_null_is_remote() -> None:
    payload = {
        "jobs": [
            {
                "id": "a1",
                "title": "Engineer",
                "jobUrl": "https://x/a1",
                "location": "Prague",
                "isRemote": None,
            }
        ]
    }
    [posting] = listing_of(parse_ashby(payload, make_source(SourceKind.ASHBY))).postings
    assert posting.location == "Prague"


@pytest.mark.parametrize(
    ("kind", "settings", "url"),
    [
        (
            SourceKind.GREENHOUSE,
            SourceSettings(),
            "boards-api.greenhouse.io/v1/boards/acme/jobs?content=true",
        ),
        (SourceKind.LEVER, SourceSettings(), "api.lever.co/v0/postings/acme?mode=json"),
        (SourceKind.WORKABLE, SourceSettings(), "/accounts/acme?details=true"),
        (
            SourceKind.REMOTIVE,
            SourceSettings(category="devops"),
            "remotive.com/api/remote-jobs?category=devops",
        ),
        (SourceKind.REMOTIVE, SourceSettings(), "remotive.com/api/remote-jobs"),
    ],
)
async def test_json_boards_request_the_seeded_url_with_their_params(
    kind: SourceKind, settings: SourceSettings, url: str
) -> None:
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(503)

    await seeded_adapter(handler, kind).fetch(make_source(kind, settings=settings))
    assert seen[0].endswith(url)
