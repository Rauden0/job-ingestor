from dataclasses import replace

import httpx
import pytest

from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.teamtailor import (
    TeamtailorAdapter,
    feed_url,
    parse_teamtailor,
)
from tests.unit.adapters.fixtures import fixture
from tests.unit.adapters.support import http_client, listing_of, make_source, seeded_settings

SETTINGS = seeded_settings(SourceKind.TEAMTAILOR)

FEED = """<?xml version="1.0"?>
<rss xmlns:tt="https://teamtailor.com/locations" version="2.0"><channel>
<item>
  <title>Python Developer</title>
  <link>https://acme.teamtailor.com/jobs/1-python</link>
  <guid>1</guid>
  <description>&lt;p&gt;Django&lt;/p&gt;</description>
  <remoteStatus>hybrid</remoteStatus>
  <tt:locations><tt:location><tt:city>Brno</tt:city><tt:country>Czechia</tt:country></tt:location></tt:locations>
</item>
<item>
  <title>Chef</title>
  <link>https://acme.teamtailor.com/jobs/2-chef</link>
  <guid>2</guid>
  <description>Cook</description>
  <remoteStatus>none</remoteStatus>
  <tt:locations><tt:location><tt:city>Vienna</tt:city></tt:location></tt:locations>
</item>
</channel></rss>"""


def test_feed_url_uses_custom_host() -> None:
    source = make_source(SourceKind.TEAMTAILOR, settings=SourceSettings(host="jobs.acme.cz"))
    assert feed_url(source, SETTINGS) == "https://jobs.acme.cz/jobs.rss"


def test_feed_url_uses_configured_default_host() -> None:
    settings = replace(SETTINGS, default_host="{slug}.careers.example")
    assert feed_url(make_source(SourceKind.TEAMTAILOR), settings) == (
        "https://acme.careers.example/jobs.rss"
    )


def test_parse_reads_locations_and_remote_status() -> None:
    postings = parse_teamtailor(FEED, make_source(SourceKind.TEAMTAILOR), 100)
    assert postings
    assert [p.location for p in postings.value.items] == ["Brno, Czechia (hybrid)", "Vienna"]
    assert postings.value.items[0].description_html == "<p>Django</p>"


@pytest.mark.parametrize(
    ("status", "location"),
    [
        ("hybrid", "Stockholm, Sweden (hybrid)"),
        ("fully", "Stockholm, Sweden (remote)"),
        ("temporary", "Stockholm, Sweden (remote)"),
        ("none", "Stockholm, Sweden"),
    ],
)
def test_parse_labels_hybrid_jobs_hybrid_not_remote(status: str, location: str) -> None:
    """R-24: `remoteStatus` hybrid used to be labelled remote."""
    feed = fixture("teamtailor.rss").replace(
        "<remoteStatus>hybrid</remoteStatus>", f"<remoteStatus>{status}</remoteStatus>"
    )
    postings = parse_teamtailor(feed, make_source(SourceKind.TEAMTAILOR), 100)
    assert postings
    assert [p.location for p in postings.value.items] == [location, "Stockholm, Sweden"]


def test_parse_rejects_broken_xml() -> None:
    assert not parse_teamtailor("<rss", make_source(SourceKind.TEAMTAILOR), 100)


EMPTY = '<?xml version="1.0"?><rss version="2.0"><channel></channel></rss>'


async def test_fetch_pages_until_short_page() -> None:
    offsets: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        offsets.append(request.url.params["offset"])
        return httpx.Response(200, text=FEED if len(offsets) == 1 else EMPTY)

    adapter = TeamtailorAdapter(http_client(handler), replace(SETTINGS, page_size=2))
    listing = listing_of(await adapter.fetch(make_source(SourceKind.TEAMTAILOR)))

    assert offsets == ["0", "2"]
    assert listing.complete
    assert len(listing.postings) == 2


async def test_fetch_ends_on_a_short_page_even_when_descriptions_contain_item_tags() -> None:
    offsets: list[str] = []
    feed = FEED.replace(
        "<description>Cook</description>", "<description><![CDATA[<item>]]></description>"
    )

    def handler(request: httpx.Request) -> httpx.Response:
        offsets.append(request.url.params["offset"])
        return httpx.Response(200, text=feed)

    adapter = TeamtailorAdapter(http_client(handler), replace(SETTINGS, page_size=3))
    listing = listing_of(await adapter.fetch(make_source(SourceKind.TEAMTAILOR)))

    assert offsets == ["0"]
    assert listing.complete
