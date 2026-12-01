import json
import re
from collections.abc import Iterator

from job_ingestor.domain.errors import CrawlError
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    collect_each,
    element_bodies,
    remote_location,
)
from job_ingestor.infrastructure.http import HttpClient, Page

_LD_JSON_TYPE_RE = re.compile(r"\btype\s*=\s*[\"']?application/ld\+json\b", re.I)

type Node = dict[str, object]


def extract_job_postings(page: Page, company: str) -> tuple[Posting, ...]:
    nodes = (node for block in _ld_blocks(page.text) for node in _walk(block))
    return tuple(_posting(node, page.url, company) for node in nodes if _is_job_posting(node))


def _ld_blocks(text: str) -> Iterator[object]:
    for body in element_bodies(text, "script", _is_ld_json):
        try:
            yield json.loads(body)
        except (ValueError, RecursionError):
            continue


def _is_ld_json(opening_tag: str) -> bool:
    return _LD_JSON_TYPE_RE.search(opening_tag) is not None


def _walk(value: object) -> Iterator[Node]:
    if isinstance(value, list):
        for item in value:
            yield from _walk(item)
    if isinstance(value, dict):
        yield value
        yield from _walk(value.get("@graph"))


def _is_job_posting(node: Node) -> bool:
    kind = node.get("@type")
    return kind == "JobPosting" or (isinstance(kind, list) and "JobPosting" in kind)


def _posting(node: Node, page_url: str, company: str) -> Posting:
    url = _text(node.get("url")) or page_url
    return Posting(
        external_id=_identifier(node.get("identifier")) or url,
        url=url,
        title=_text(node.get("title")) or "",
        company=_name(node.get("hiringOrganization")) or company,
        location=_location(node),
        description_html=_text(node.get("description")) or "",
    )


def _text(value: object) -> str | None:
    return value.strip() if isinstance(value, str) and value.strip() else None


def _name(value: object) -> str | None:
    if isinstance(value, dict):
        return _text(value.get("name"))
    return _text(value)


def _identifier(value: object) -> str | None:
    if isinstance(value, dict):
        value = value.get("value")
    return _text(str(value)) if isinstance(value, str | int) else None


def _location(node: Node) -> str | None:
    places = [_place(item) for item in _as_list(node.get("jobLocation"))]
    text = "; ".join(p for p in places if p) or None
    return remote_location(text, node.get("jobLocationType") == "TELECOMMUTE")


def _place(value: object) -> str | None:
    address = value.get("address") if isinstance(value, dict) else None
    if not isinstance(address, dict):
        return None
    parts = [_name(address.get(k)) for k in ("addressLocality", "addressCountry")]
    return ", ".join(p for p in parts if p) or None


def _as_list(value: object) -> list[object]:
    return value if isinstance(value, list) else [value]


class JsonLdAdapter:
    def __init__(self, http: HttpClient) -> None:
        self._http = http

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        pages = await collect_each(source.settings.page_urls, self._http.get_page)
        if not pages:
            return pages
        postings = tuple(
            p for page in pages.value.items for p in extract_job_postings(page, source.slug)
        )
        return Ok(Listing(postings, complete=pages.value.complete))
