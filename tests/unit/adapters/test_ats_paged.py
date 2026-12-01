import httpx

from job_ingestor.domain.errors import ParseFailed, RateLimited
from job_ingestor.domain.result import Err
from job_ingestor.domain.source import SourceKind
from job_ingestor.infrastructure.adapters.personio import parse_personio
from job_ingestor.infrastructure.adapters.recruitee import parse_recruitee
from job_ingestor.infrastructure.adapters.smartrecruiters import (
    SmartRecruitersAdapter,
    SmartRecruitersLocation,
    location_text,
)
from job_ingestor.infrastructure.adapters.workable import parse_workable
from tests.unit.adapters.support import http_client, listing_of, make_source, seeded_settings

PERSONIO_JOB_URL = seeded_settings(SourceKind.PERSONIO).job_url


def smartrecruiters_handler(request: httpx.Request) -> httpx.Response:
    if request.url.path.endswith("/postings"):
        return httpx.Response(
            200,
            json={
                "totalFound": 1,
                "content": [
                    {
                        "id": "77",
                        "name": "Java Dev",
                        "company": {"identifier": "Visa", "name": "Visa Inc."},
                        "location": {"city": "Brno"},
                    }
                ],
            },
        )
    sections = {
        "jobDescription": {"title": "Role", "text": "<p>Code</p>"},
        "qualifications": {"title": "You", "text": "<p>Java</p>"},
    }
    return httpx.Response(200, json={"jobAd": {"sections": sections}})


async def test_smartrecruiters_combines_sections_in_order() -> None:
    adapter = SmartRecruitersAdapter(
        http_client(smartrecruiters_handler), seeded_settings(SourceKind.SMARTRECRUITERS)
    )
    listing = listing_of(await adapter.fetch(make_source(SourceKind.SMARTRECRUITERS, "Visa")))
    [posting] = listing.postings
    assert posting.url == "https://jobs.smartrecruiters.com/Visa/77"
    assert posting.company == "Visa Inc."
    assert posting.description_html == "<h3>Role</h3><p>Code</p>\n<h3>You</h3><p>Java</p>"
    assert listing.complete


def test_smartrecruiters_location_text_marks_remote() -> None:
    assert location_text(SmartRecruitersLocation(city="Brno", country="cz")) == "Brno, cz"
    assert location_text(SmartRecruitersLocation(remote=True)) == "Remote"


def test_parse_workable_uses_account_name_and_remote_flag() -> None:
    payload = {
        "name": "Hugging Face",
        "jobs": [
            {
                "shortcode": "AB1",
                "title": "ML Engineer",
                "url": "https://apply.workable.com/huggingface/j/AB1/",
                "city": "Paris",
                "country": "France",
                "telecommuting": True,
                "description": "<p>ML</p>",
            }
        ],
    }
    [posting] = listing_of(parse_workable(payload, make_source(SourceKind.WORKABLE))).postings
    assert posting.company == "Hugging Face"
    assert posting.location == "Paris, France (remote)"


def test_parse_recruitee_appends_requirements() -> None:
    payload = {
        "offers": [
            {
                "id": 9,
                "title": "Backend",
                "careers_url": "https://acme.recruitee.com/o/backend",
                "location": "Prague",
                "description": "<p>About</p>",
                "requirements": "<p>Go</p>",
            }
        ]
    }
    [posting] = listing_of(parse_recruitee(payload, make_source(SourceKind.RECRUITEE))).postings
    assert posting.external_id == "9"
    assert posting.description_html == "<p>About</p>\n<p>Go</p>"


PERSONIO_XML = """<?xml version="1.0" encoding="UTF-8"?>
<workzag-jobs>
  <position>
    <id>123</id>
    <office>Brno</office>
    <name>QA Engineer</name>
    <jobDescriptions>
      <jobDescription><name>Tasks</name><value><![CDATA[<p>Test</p>]]></value></jobDescription>
      <jobDescription><name>Profile</name><value><![CDATA[<p>Python</p>]]></value></jobDescription>
    </jobDescriptions>
  </position>
</workzag-jobs>"""


def test_parse_personio_reads_positions() -> None:
    [posting] = listing_of(
        parse_personio(PERSONIO_XML, make_source(SourceKind.PERSONIO), PERSONIO_JOB_URL)
    ).postings
    assert posting.url == "https://acme.jobs.personio.de/job/123"
    assert posting.location == "Brno"
    assert posting.description_html == "<h3>Tasks</h3><p>Test</p>\n<h3>Profile</h3><p>Python</p>"


def test_parse_personio_rejects_malformed_xml() -> None:
    result = parse_personio("<workzag-jobs>", make_source(SourceKind.PERSONIO), PERSONIO_JOB_URL)
    assert isinstance(result, Err)
    assert isinstance(result.error, ParseFailed)


async def test_smartrecruiters_stops_detail_requests_at_the_first_429() -> None:
    details: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/postings"):
            content = [{"id": str(n), "name": f"Job {n}"} for n in range(5)]
            return httpx.Response(200, json={"totalFound": 5, "content": content})
        details.append(request.url.path)
        return httpx.Response(429)

    client = SmartRecruitersAdapter(
        http_client(handler), seeded_settings(SourceKind.SMARTRECRUITERS)
    )
    result = await client.fetch(make_source(SourceKind.SMARTRECRUITERS))

    assert isinstance(result, Err)
    assert isinstance(result.error, RateLimited)
    assert len(details) == 1
