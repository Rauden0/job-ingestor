import codecs
from collections.abc import Callable

import httpx
import pytest

from job_ingestor.domain.result import Ok
from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.infrastructure.adapters.rss import RssAdapter
from job_ingestor.infrastructure.adapters.sitemap import SitemapAdapter
from tests.unit.adapters.support import http_client, listing_of, make_source, seeded_settings

CZECH = "Účetní, Plzeň, Ústí nad Labem, Žďár"


def serving(body: bytes, content_type: str) -> Callable[[httpx.Request], httpx.Response]:
    return lambda request: httpx.Response(200, content=body, headers={"content-type": content_type})


async def xml_of(body: bytes, content_type: str = "application/xml") -> str:
    fetched = await http_client(serving(body, content_type)).fetch_xml("https://x.io/feed")
    assert isinstance(fetched, Ok)
    return fetched.value


async def text_of(body: bytes, content_type: str = "text/html") -> str:
    fetched = await http_client(serving(body, content_type)).fetch_text("https://x.io/page")
    assert isinstance(fetched, Ok)
    return fetched.value


def xml_document(encoding: str) -> bytes:
    return f'<?xml version="1.0" encoding="{encoding}"?><t>{CZECH}</t>'.encode(encoding)


@pytest.mark.parametrize("encoding", ["windows-1250", "iso-8859-2", "utf-8"])
async def test_xml_is_decoded_by_its_declaration_without_a_header_charset(encoding: str) -> None:
    assert CZECH in await xml_of(xml_document(encoding))


async def test_xml_declaration_wins_over_a_server_default_charset() -> None:
    text = await xml_of(xml_document("windows-1250"), "text/xml; charset=utf-8")
    assert CZECH in text


async def test_xml_without_a_declaration_uses_the_header_charset() -> None:
    body = f"<t>{CZECH}</t>".encode("iso-8859-2")
    assert CZECH in await xml_of(body, "application/xml; charset=iso-8859-2")


async def test_xml_byte_order_mark_wins() -> None:
    body = codecs.BOM_UTF8 + f'<?xml version="1.0" encoding="latin-1"?><t>{CZECH}</t>'.encode()
    assert CZECH in await xml_of(body, "text/xml; charset=windows-1250")


async def test_html_meta_charset_is_used_when_the_header_names_none() -> None:
    body = f'<html><head><meta charset="windows-1250"></head><p>{CZECH}</p>'.encode("cp1250")
    assert CZECH in await text_of(body)


async def test_html_http_equiv_charset_is_used_when_the_header_names_none() -> None:
    head = '<meta http-equiv="Content-Type" content="text/html; charset=iso-8859-2">'
    body = f"<html><head>{head}</head><p>{CZECH}</p>".encode("iso-8859-2")
    assert CZECH in await text_of(body)


async def test_header_charset_wins_over_html_meta() -> None:
    body = f'<meta charset="iso-8859-2"><p>{CZECH}</p>'.encode("cp1250")
    assert CZECH in await text_of(body, "text/html; charset=windows-1250")


async def test_meta_charset_past_the_prescan_window_is_ignored() -> None:
    body = b" " * 2000 + '<meta charset="windows-1250">Plzeň'.encode("cp1250")
    assert "Plze\N{REPLACEMENT CHARACTER}" in await text_of(body)


async def test_unknown_charset_falls_back_to_utf8() -> None:
    body = f'<meta charset="no-such-charset"><p>{CZECH}</p>'.encode()
    assert CZECH in await text_of(body)


FEED = f"""<?xml version="1.0" encoding="windows-1250"?>
<rss version="2.0"><channel><item><guid>1</guid><title>{CZECH}</title>
<link>https://acme.cz/jobs/1</link><description>Mzda dle dohody</description></item>
</channel></rss>"""


async def test_rss_feed_in_windows_1250_keeps_its_czech_titles() -> None:
    client = http_client(serving(FEED.encode("cp1250"), "application/rss+xml"))
    source = make_source(SourceKind.RSS, settings=SourceSettings(feed_url="https://acme.cz/rss"))

    listing = listing_of(await RssAdapter(client).fetch(source))

    assert [p.title for p in listing.postings] == [CZECH]


async def test_sitemap_in_iso_8859_2_requests_its_pages_by_their_real_urls() -> None:
    sitemap = (
        '<?xml version="1.0" encoding="iso-8859-2"?>'
        '<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">'
        "<url><loc>https://acme.cz/práce/účetní/</loc></url></urlset>"
    ).encode("iso-8859-2")
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(request.url.raw_path.decode())
        if request.url.path == "/sitemap.xml":
            return httpx.Response(200, content=sitemap, headers={"content-type": "text/xml"})
        return httpx.Response(200, text="")

    source = make_source(
        SourceKind.SITEMAP, settings=SourceSettings(sitemap_url="https://acme.cz/sitemap.xml")
    )
    await SitemapAdapter(http_client(handler), seeded_settings(SourceKind.SITEMAP)).fetch(source)

    assert "/pr%C3%A1ce/%C3%BA%C4%8Detn%C3%AD/" in requested
