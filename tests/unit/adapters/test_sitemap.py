import gzip
import time
from dataclasses import replace
from datetime import UTC, datetime

import httpx
import pytest

from job_ingestor.domain.errors import FetchFailed, RateLimited
from job_ingestor.domain.result import Err, Ok
from job_ingestor.domain.source import Source, SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.sitemap import (
    RobotsRules,
    SitemapAdapter,
    matching_pages,
    parse_lastmod,
    parse_sitemap,
    robots_parser,
    select_pages,
)
from job_ingestor.infrastructure.http import FetchLimits
from tests.unit.adapters.support import http_client, listing_of, make_source, seeded_settings

NS = 'xmlns="http://www.sitemaps.org/schemas/sitemap/0.9"'
INDEX = f"<sitemapindex {NS}><sitemap><loc>https://jobs.acme.com/jobs.xml</loc></sitemap></sitemapindex>"
JOBS = (
    f"<urlset {NS}>"
    "<url><loc>https://jobs.acme.com/job/Prague-Developer/1/</loc></url>"
    "<url><loc>https://jobs.acme.com/job/Prague-Private/2/</loc></url>"
    "<url><loc>https://jobs.acme.com/job/Berlin-Developer/3/</loc></url>"
    "<url><loc>https://jobs.acme.com/about/</loc></url>"
    "</urlset>"
)
ROBOTS = "User-agent: *\nDisallow: /job/Prague-Private/\n"
JOB_PAGE = """<script type="application/ld+json">{"@type": "JobPosting", "title": "Developer",
"identifier": {"value": "1"}, "description": "<p>Java</p>",
"jobLocation": {"address": {"addressLocality": "Prague", "addressCountry": "CZ"}}}</script>"""

SITEMAP_SETTINGS = seeded_settings(SourceKind.SITEMAP)


def test_parse_sitemap_index_and_urlset() -> None:
    source = make_source(SourceKind.SITEMAP)
    index = parse_sitemap(INDEX, source)
    urls = parse_sitemap(JOBS, source)
    assert index and index.value.children == ("https://jobs.acme.com/jobs.xml",)
    assert urls and len(urls.value.pages) == 4


def test_parse_sitemap_rejects_broken_xml() -> None:
    assert not parse_sitemap("<urlset", make_source(SourceKind.SITEMAP))


@pytest.mark.parametrize(
    "xml",
    [
        "<urlset><url><loc>https://jobs.acme.com/job/1/</loc></url></urlset>",
        '<html xmlns="http://www.w3.org/1999/xhtml"><body>Oops</body></html>',
        f"<url {NS}><loc>https://jobs.acme.com/job/1/</loc></url>",
    ],
)
def test_parse_sitemap_rejects_a_document_that_is_not_a_sitemap(xml: str) -> None:
    result = parse_sitemap(xml, make_source(SourceKind.SITEMAP))

    assert isinstance(result, Err)
    assert "not a sitemap" in result.error.message


def test_select_pages_applies_pattern_and_robots() -> None:
    source = make_source(SourceKind.SITEMAP, settings=SourceSettings(url_pattern=r"/job/Prague"))
    urls = parse_sitemap(JOBS, source)
    assert urls
    rules = RobotsRules({"https://jobs.acme.com": robots_parser(ROBOTS)})
    selected = select_pages(urls.value.pages, source, rules)
    assert selected == ("https://jobs.acme.com/job/Prague-Developer/1/",)


async def test_fetch_follows_index_and_extracts_json_ld() -> None:
    responses = {
        "/sitemap.xml": INDEX,
        "/jobs.xml": JOBS,
        "/robots.txt": ROBOTS,
        "/job/Prague-Developer/1/": JOB_PAGE,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        body = responses.get(request.url.path)
        return httpx.Response(200, text=body) if body else httpx.Response(404)

    source = make_source(
        SourceKind.SITEMAP,
        settings=SourceSettings(
            sitemap_url="https://jobs.acme.com/sitemap.xml", url_pattern=r"/job/Prague"
        ),
    )
    listing = listing_of(await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(source))

    (posting,) = listing.postings
    assert (posting.external_id, posting.location) == ("1", "Prague, CZ")
    assert listing.complete


async def test_fetch_marks_truncated_listing_incomplete() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        body = {"/sitemap.xml": JOBS, "/robots.txt": ""}.get(request.url.path, JOB_PAGE)
        return httpx.Response(200, text=body)

    source = make_source(
        SourceKind.SITEMAP,
        settings=SourceSettings(sitemap_url="https://jobs.acme.com/sitemap.xml", max_pages=1),
    )
    listing = listing_of(await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(source))
    assert not listing.complete


def dated_urlset(*entries: tuple[str, str | None]) -> str:
    urls = "".join(
        f"<url><loc>https://jobs.acme.com{path}</loc>"
        + (f"<lastmod>{lastmod}</lastmod>" if lastmod else "")
        + "</url>"
        for path, lastmod in entries
    )
    return f"<urlset {NS}>{urls}</urlset>"


async def test_fetch_cut_at_max_pages_keeps_the_newest_pages() -> None:
    """R-21: the cut used to keep the first pages in file order, often the oldest postings."""
    sitemap = dated_urlset(
        ("/job/old/", "2025-01-10"),
        ("/job/undated/", None),
        ("/job/newest/", "2026-11-28T09:30:00+01:00"),
        ("/job/broken-date/", "last tuesday"),
        ("/job/newer/", "2026-11-27T23:00:00Z"),
        ("/job/middle/", "2026-06-01"),
    )
    fetched: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path in ("/sitemap.xml", "/robots.txt"):
            return httpx.Response(200, text=sitemap if request.url.path == "/sitemap.xml" else "")
        fetched.append(request.url.path)
        return httpx.Response(200, text=JOB_PAGE)

    source = make_source(
        SourceKind.SITEMAP,
        settings=SourceSettings(sitemap_url="https://jobs.acme.com/sitemap.xml", max_pages=4),
    )
    listing = listing_of(await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(source))

    assert fetched == ["/job/newest/", "/job/newer/", "/job/middle/", "/job/old/"]
    assert not listing.complete


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("2026-11-28", datetime(2026, 11, 28, tzinfo=UTC)),
        ("2026-11-28T09:30:00+01:00", datetime(2026, 11, 28, 8, 30, tzinfo=UTC)),
        ("2026-11-28T09:30Z", datetime(2026, 11, 28, 9, 30, tzinfo=UTC)),
        ("0001-01-01T00:00:00+05:00", None),
        ("last tuesday", None),
        (None, None),
    ],
)
def test_parse_lastmod_reads_w3c_datetimes_in_utc(text: str | None, expected: object) -> None:
    assert parse_lastmod(text) == expected


async def test_child_sitemaps_cut_at_the_limit_keep_the_newest() -> None:
    index = (
        f"<sitemapindex {NS}>"
        "<sitemap><loc>https://jobs.acme.com/old.xml</loc><lastmod>2024-03-01</lastmod></sitemap>"
        "<sitemap><loc>https://jobs.acme.com/new.xml</loc><lastmod>2026-11-29</lastmod></sitemap>"
        "</sitemapindex>"
    )
    responses = {
        "/sitemap.xml": index,
        "/new.xml": ONE_JOB,
        "/robots.txt": "",
        "/job/Prague-Developer/1/": JOB_PAGE,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=responses[request.url.path])

    adapter = SitemapAdapter(http_client(handler), replace(SITEMAP_SETTINGS, max_child_sitemaps=1))
    listing = listing_of(await adapter.fetch(sitemap_source()))
    assert len(listing.postings) == 1
    assert not listing.complete


def _two_child_index(*children: str) -> str:
    entries = "".join(f"<sitemap><loc>https://jobs.acme.com{c}</loc></sitemap>" for c in children)
    return f"<sitemapindex {NS}>{entries}</sitemapindex>"


ONE_JOB = (
    f"<urlset {NS}><url><loc>https://jobs.acme.com/job/Prague-Developer/1/</loc></url></urlset>"
)


async def test_one_failing_child_sitemap_makes_the_listing_incomplete() -> None:
    responses = {
        "/sitemap.xml": _two_child_index("/jobs.xml", "/broken.xml"),
        "/jobs.xml": ONE_JOB,
        "/robots.txt": "",
        "/job/Prague-Developer/1/": JOB_PAGE,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        body = responses.get(request.url.path)
        return httpx.Response(200, text=body) if body is not None else httpx.Response(503)

    source = make_source(
        SourceKind.SITEMAP, settings=SourceSettings(sitemap_url="https://jobs.acme.com/sitemap.xml")
    )
    listing = listing_of(await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(source))
    assert len(listing.postings) == 1
    assert not listing.complete


async def test_stale_job_page_is_left_out_and_the_listing_stays_complete() -> None:
    three_jobs = (
        f"<urlset {NS}>"
        + "".join(f"<url><loc>https://jobs.acme.com/job/{n}/</loc></url>" for n in (1, 2, 3))
        + "</urlset>"
    )
    responses = {"/sitemap.xml": three_jobs, "/robots.txt": ""}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/job/3/":
            return httpx.Response(404)
        body = responses.get(request.url.path, JOB_PAGE.replace('"1"', f'"{request.url.path}"'))
        return httpx.Response(200, text=body)

    source = make_source(
        SourceKind.SITEMAP, settings=SourceSettings(sitemap_url="https://jobs.acme.com/sitemap.xml")
    )
    listing = listing_of(await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(source))

    assert [p.external_id for p in listing.postings] == ["/job/1/", "/job/2/"]
    assert listing.complete


async def test_missing_child_sitemap_makes_the_listing_incomplete() -> None:
    """A child sitemap that is gone may have listed postings that still exist."""
    responses = {
        "/sitemap.xml": _two_child_index("/jobs.xml", "/gone.xml"),
        "/jobs.xml": ONE_JOB,
        "/robots.txt": "",
        "/job/Prague-Developer/1/": JOB_PAGE,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        body = responses.get(request.url.path)
        return httpx.Response(200, text=body) if body is not None else httpx.Response(404)

    source = make_source(
        SourceKind.SITEMAP, settings=SourceSettings(sitemap_url="https://jobs.acme.com/sitemap.xml")
    )
    listing = listing_of(await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(source))
    assert len(listing.postings) == 1
    assert not listing.complete


async def test_child_sitemaps_beyond_the_limit_make_the_listing_incomplete() -> None:
    responses = {
        "/sitemap.xml": _two_child_index("/jobs.xml", "/more.xml"),
        "/jobs.xml": ONE_JOB,
        "/more.xml": ONE_JOB,
        "/robots.txt": "",
        "/job/Prague-Developer/1/": JOB_PAGE,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=responses[request.url.path])

    settings = replace(SITEMAP_SETTINGS, max_child_sitemaps=1)
    source = make_source(
        SourceKind.SITEMAP, settings=SourceSettings(sitemap_url="https://jobs.acme.com/sitemap.xml")
    )
    listing = listing_of(await SitemapAdapter(http_client(handler), settings).fetch(source))
    assert len(listing.postings) == 1
    assert not listing.complete


def test_url_pattern_with_nested_quantifiers_matches_in_linear_time() -> None:
    source = make_source(SourceKind.SITEMAP, settings=SourceSettings(url_pattern=r"(a+)+$"))
    urls = ("https://acme.com/" + "a" * 50_000 + "!",)
    started = time.monotonic()
    assert matching_pages(urls, source) == ()
    assert time.monotonic() - started < 1


def test_robots_rules_with_wildcards_and_longest_match_are_honoured() -> None:
    """The image's Python 3.12 `RobotFileParser` ignores wildcards and takes the first
    matching line instead of the longest."""
    source = make_source(SourceKind.SITEMAP)
    robots = "User-agent: *\nDisallow: /\nAllow: /job/\nDisallow: /job/*-Private/\n"
    rules = RobotsRules({"https://jobs.acme.com": robots_parser(robots)})
    urls = parse_sitemap(JOBS, source)
    assert urls
    assert select_pages(urls.value.pages, source, rules) == (
        "https://jobs.acme.com/job/Prague-Developer/1/",
        "https://jobs.acme.com/job/Berlin-Developer/3/",
    )


def test_select_pages_skips_malformed_urls() -> None:
    urls = ("https://acme.com/jobs/1", "http://[::1/jobs/2")
    rules = RobotsRules({"https://acme.com": robots_parser("")})
    selected = select_pages(urls, make_source(SourceKind.SITEMAP), rules)
    assert selected == ("https://acme.com/jobs/1",)


def test_pages_on_hosts_without_known_robots_are_refused() -> None:
    urls = ("https://acme.com/jobs/1", "https://other.com/jobs/2")
    rules = RobotsRules({"https://acme.com": robots_parser("")})
    assert select_pages(urls, make_source(SourceKind.SITEMAP), rules) == urls[:1]


def sitemap_source() -> Source:
    return make_source(
        SourceKind.SITEMAP, settings=SourceSettings(sitemap_url="https://jobs.acme.com/sitemap.xml")
    )


async def test_unreadable_robots_txt_fails_the_crawl() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(503)
        return httpx.Response(200, text=JOBS if request.url.path == "/sitemap.xml" else JOB_PAGE)

    result = await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(sitemap_source())

    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert result.error.status == 503


async def test_missing_robots_txt_allows_everything() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(200, text=JOBS if request.url.path == "/sitemap.xml" else JOB_PAGE)

    listing = listing_of(
        await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(sitemap_source())
    )
    assert listing.complete


async def test_robots_txt_is_read_for_every_page_host() -> None:
    sitemap = (
        f"<urlset {NS}><url><loc>https://jobs.acme.com/job/1/</loc></url>"
        "<url><loc>https://careers.other.com/job/2/</loc></url></urlset>"
    )
    robots = {"jobs.acme.com": "", "careers.other.com": "User-agent: *\nDisallow: /job/\n"}
    fetched: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        fetched.append(str(request.url))
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text=robots[request.url.host])
        return httpx.Response(200, text=sitemap if request.url.path == "/sitemap.xml" else JOB_PAGE)

    await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(sitemap_source())

    assert "https://careers.other.com/robots.txt" in fetched
    assert "https://jobs.acme.com/job/1/" in fetched
    assert "https://careers.other.com/job/2/" not in fetched


async def test_nested_sitemap_index_makes_the_listing_incomplete() -> None:
    responses = {
        "/sitemap.xml": _two_child_index("/jobs.xml", "/nested.xml"),
        "/nested.xml": _two_child_index("/deeper.xml"),
        "/jobs.xml": ONE_JOB,
        "/robots.txt": "",
        "/job/Prague-Developer/1/": JOB_PAGE,
    }

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=responses[request.url.path])

    listing = listing_of(
        await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(sitemap_source())
    )
    assert len(listing.postings) == 1
    assert not listing.complete


async def test_rate_limited_job_page_stops_the_crawl() -> None:
    sitemap = (
        f"<urlset {NS}>"
        + "".join(f"<url><loc>https://jobs.acme.com/job/{n}/</loc></url>" for n in range(5))
        + "</urlset>"
    )
    fetched: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        fetched.append(request.url.path)
        if request.url.path == "/sitemap.xml":
            return httpx.Response(200, text=sitemap)
        if request.url.path == "/robots.txt":
            return httpx.Response(200, text="")
        return httpx.Response(200 if request.url.path == "/job/0/" else 429, text=JOB_PAGE)

    result = await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(sitemap_source())

    assert isinstance(result, Err)
    assert isinstance(result.error, RateLimited)
    assert fetched.count("/job/2/") == 0


@pytest.mark.parametrize("encoded", [False, True])
async def test_a_gzip_file_child_sitemap_is_inflated(encoded: bool) -> None:
    packed = gzip.compress(JOBS.encode())
    # a server may also compress the file on the wire
    body = gzip.compress(packed) if encoded else packed
    headers = {"content-encoding": "gzip"} if encoded else {}

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/jobs.xml":
            return httpx.Response(200, headers=headers, stream=httpx.ByteStream(body))
        if request.url.path == "/sitemap.xml":
            return httpx.Response(200, text=INDEX)
        if request.url.path == "/job/Prague-Developer/1/":
            return httpx.Response(200, text=JOB_PAGE)
        return httpx.Response(404)

    source = make_source(
        SourceKind.SITEMAP,
        settings=SourceSettings(
            sitemap_url="https://jobs.acme.com/sitemap.xml", url_pattern=r"/job/Prague"
        ),
    )
    listing = listing_of(await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(source))

    assert [p.external_id for p in listing.postings] == ["1"]
    assert listing.complete


@pytest.mark.parametrize("packed", [False, True])
async def test_sitemaps_have_their_own_size_limit(packed: bool) -> None:
    xml = JOBS.encode() + b" " * 5000
    body = gzip.compress(xml) if packed else xml

    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, stream=httpx.ByteStream(body))

    roomy = http_client(handler, limits=FetchLimits(max_bytes=100, max_sitemap_bytes=len(xml)))
    assert await roomy.fetch_sitemap("https://jobs.acme.com/a.xml.gz") == Ok(xml.decode())
    tight = http_client(handler, limits=FetchLimits(max_sitemap_bytes=len(xml) - 1))
    result = await tight.fetch_sitemap("https://jobs.acme.com/a.xml.gz")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "larger than" in result.error.reason


async def test_a_truncated_gzip_sitemap_is_a_fetch_failure() -> None:
    body = gzip.compress(JOBS.encode())[:-10]
    client = http_client(lambda r: httpx.Response(200, stream=httpx.ByteStream(body)))
    result = await client.fetch_sitemap("https://jobs.acme.com/a.xml.gz")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "truncated" in result.error.reason


@pytest.mark.parametrize(
    ("page_host", "foreign"), [("jobs.acme.com", False), ("pages.elsewhere.io", True)]
)
async def test_a_rate_limit_from_a_page_host_says_whether_it_is_the_sitemap_host(
    page_host: str, foreign: bool
) -> None:
    page = f"https://{page_host}/job/1"

    urlset = (
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        f"<url><loc>{page}</loc></url></urlset>"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/sitemap.xml":
            return httpx.Response(200, text=urlset)
        if request.url.path == "/robots.txt":
            return httpx.Response(404)
        return httpx.Response(429, headers={"retry-after": "12"})

    result = await SitemapAdapter(http_client(handler), SITEMAP_SETTINGS).fetch(sitemap_source())

    assert result == Err(RateLimited(page, 12.0, foreign_host=foreign))
