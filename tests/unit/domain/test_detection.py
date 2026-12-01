import time

import pytest

from job_ingestor.domain.detection import detect_sources
from job_ingestor.domain.source import SourceDraft, SourceKind, SourceSettings


@pytest.mark.parametrize(
    ("url", "kind", "slug"),
    [
        ("https://boards.greenhouse.io/jamf/jobs/123", SourceKind.GREENHOUSE, "jamf"),
        ("https://job-boards.greenhouse.io/gitlab", SourceKind.GREENHOUSE, "gitlab"),
        (
            "https://boards.greenhouse.io/embed/job_board?for=shipmonk",
            SourceKind.GREENHOUSE,
            "shipmonk",
        ),
        ("https://jobs.lever.co/oxylabs/abc-def", SourceKind.LEVER, "oxylabs"),
        ("https://jobs.eu.lever.co/acme", SourceKind.LEVER, "acme"),
        ("https://jobs.ashbyhq.com/kiwi.com/123", SourceKind.ASHBY, "kiwi.com"),
        ("https://jobs.smartrecruiters.com/Visa/7438", SourceKind.SMARTRECRUITERS, "Visa"),
        ("https://apply.workable.com/huggingface/j/1/", SourceKind.WORKABLE, "huggingface"),
        ("https://productboard.recruitee.com/o/backend", SourceKind.RECRUITEE, "productboard"),
        ("https://acme.jobs.personio.de/job/42", SourceKind.PERSONIO, "acme"),
    ],
)
def test_detect_sources_recognizes_ats_urls(url: str, kind: SourceKind, slug: str) -> None:
    assert detect_sources(url) == (SourceDraft(kind, slug),)


def test_detect_sources_reads_workday_host_and_site() -> None:
    found = detect_sources("https://nxp.wd3.myworkdayjobs.com/en-US/careers/job/Brno/x")
    settings = SourceSettings(host="nxp.wd3.myworkdayjobs.com", site="careers")
    assert found == (SourceDraft(SourceKind.WORKDAY, "nxp", settings),)


def test_detect_sources_finds_nothing_in_an_unknown_url() -> None:
    assert detect_sources("https://example.com/careers") == ()


def test_detect_sources_finds_unique_links_in_page() -> None:
    html = """
        <a href="https://jobs.lever.co/acme/1">A</a>
        <a href="https://jobs.lever.co/acme/2">B</a>
        <iframe src="https://boards.greenhouse.io/embed/job_board?for=acme"></iframe>
    """
    assert detect_sources(html) == (
        SourceDraft(SourceKind.GREENHOUSE, "acme"),
        SourceDraft(SourceKind.LEVER, "acme"),
    )


def test_detects_newer_ats_hosts() -> None:
    text = (
        "https://acme.bamboohr.com/careers https://beta.teamtailor.com/jobs "
        "https://gamma.breezy.hr/ https://delta.pinpointhq.com/postings"
    )
    assert [(d.kind.value, d.slug) for d in detect_sources(text)] == [
        ("bamboohr", "acme"),
        ("teamtailor", "beta"),
        ("breezy", "gamma"),
        ("pinpoint", "delta"),
    ]


def test_detects_hosts_with_dotted_and_dashed_prefixes() -> None:
    text = (
        "see https://careers.acme.recruitee.com/o/x and https://big-co.wd5.myworkdayjobs.com/Jobs"
    )
    drafts = detect_sources(text)
    assert [(d.kind.value, d.slug) for d in drafts] == [
        ("recruitee", "careers.acme"),
        ("workday", "big-co"),
    ]


@pytest.mark.parametrize("filler", ["a.", "a-", "a"])
def test_detection_runs_in_linear_time_on_hostile_pages(filler: str) -> None:
    page = filler * 500_000
    started = time.perf_counter()
    assert detect_sources(page) == ()
    assert time.perf_counter() - started < 2.0
