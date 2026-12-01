from collections.abc import Callable
from typing import Any

import httpx
import pytest

from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.posting import Listing
from job_ingestor.domain.result import Err, Result
from job_ingestor.domain.source import Source, SourceKind
from job_ingestor.infrastructure.adapters.arbeitnow import ArbeitnowAdapter
from job_ingestor.infrastructure.adapters.ashby import parse_ashby
from job_ingestor.infrastructure.adapters.breezy import parse_breezy
from job_ingestor.infrastructure.adapters.greenhouse import parse_greenhouse
from job_ingestor.infrastructure.adapters.lever import parse_lever
from job_ingestor.infrastructure.adapters.pinpoint import parse_pinpoint
from job_ingestor.infrastructure.adapters.recruitee import parse_recruitee
from job_ingestor.infrastructure.adapters.remoteok import parse_remoteok
from job_ingestor.infrastructure.adapters.remotive import parse_remotive
from job_ingestor.infrastructure.adapters.workable import parse_workable
from tests.unit.adapters.fixtures import json_fixture
from tests.unit.adapters.support import http_client, listing_of, make_source, seeded_settings

type Parse = Callable[[Any, Source], Result[Listing, ParseFailed]]

# fails every board's item model: a nested id, a null title and position
MALFORMED = {"id": {"nested": 1}, "title": None, "position": None, "name": None}

WORKABLE = {
    "name": "Acme",
    "jobs": [{"shortcode": "AB1", "title": "ML Engineer", "url": "https://apply.workable.com/j/1"}],
}
RECRUITEE = {
    "offers": [{"id": 9, "title": "Backend", "careers_url": "https://acme.recruitee.com/o/b"}]
}

# (parse, kind, payload, key of the item list or None for a top-level list)
BOARDS: list[tuple[Parse, SourceKind, Any, str | None]] = [
    (parse_greenhouse, SourceKind.GREENHOUSE, json_fixture("greenhouse.json"), "jobs"),
    (parse_lever, SourceKind.LEVER, json_fixture("lever.json"), None),
    (parse_ashby, SourceKind.ASHBY, json_fixture("ashby.json"), "jobs"),
    (parse_breezy, SourceKind.BREEZY, json_fixture("breezy.json"), None),
    (parse_pinpoint, SourceKind.PINPOINT, json_fixture("pinpoint.json"), "data"),
    (parse_workable, SourceKind.WORKABLE, WORKABLE, "jobs"),
    (parse_recruitee, SourceKind.RECRUITEE, RECRUITEE, "offers"),
    (parse_remotive, SourceKind.REMOTIVE, json_fixture("remotive.json"), "jobs"),
    (parse_remoteok, SourceKind.REMOTEOK, json_fixture("remoteok.json"), None),
]


def with_items(payload: Any, key: str | None, items: list[object]) -> Any:
    if key is None:
        return items
    return {**payload, key: items}


def items_of(payload: Any, key: str | None) -> list[object]:
    return list(payload if key is None else payload[key])


@pytest.mark.parametrize(("parse", "kind", "payload", "key"), BOARDS)
def test_board_leaves_out_a_malformed_item_and_marks_the_listing_incomplete(
    parse: Parse, kind: SourceKind, payload: Any, key: str | None
) -> None:
    """R-20: one malformed item used to fail the whole source."""
    source = make_source(kind)
    expected = [p.external_id for p in listing_of(parse(payload, source)).postings]
    items = items_of(payload, key)
    broken = with_items(payload, key, [*items[:1], MALFORMED, *items[1:]])

    listing = listing_of(parse(broken, source))

    assert [p.external_id for p in listing.postings] == expected
    assert not listing.complete


@pytest.mark.parametrize(("parse", "kind", "payload", "key"), BOARDS)
def test_board_whose_every_item_is_malformed_fails(
    parse: Parse, kind: SourceKind, payload: Any, key: str | None
) -> None:
    result = parse(with_items(payload, key, [MALFORMED, MALFORMED]), make_source(kind))

    assert isinstance(result, Err)
    assert isinstance(result.error, ParseFailed)


@pytest.mark.parametrize(("parse", "kind", "payload", "key"), BOARDS)
def test_board_without_items_is_a_complete_empty_listing(
    parse: Parse, kind: SourceKind, payload: Any, key: str | None
) -> None:
    if kind in (SourceKind.REMOTIVE, SourceKind.REMOTEOK):
        pytest.skip("windowed feeds are never complete")

    listing = listing_of(parse(with_items(payload, key, []), make_source(kind)))

    assert listing.postings == ()
    assert listing.complete


async def test_arbeitnow_page_with_a_malformed_item_makes_the_listing_incomplete() -> None:
    job = {
        "slug": "dev-1",
        "company_name": "Gmbh",
        "title": "Dev",
        "url": "https://www.arbeitnow.com/jobs/dev-1",
    }

    def handler(request: httpx.Request) -> httpx.Response:
        links: dict[str, str | None]
        if request.url.params["page"] == "1":
            data, links = [MALFORMED, job], {"next": "https://x?page=2"}
        else:
            data, links = [{**job, "slug": "dev-2"}], {"next": None}
        return httpx.Response(200, json={"data": data, "links": links})

    adapter = ArbeitnowAdapter(http_client(handler), seeded_settings(SourceKind.ARBEITNOW))
    listing = listing_of(await adapter.fetch(make_source(SourceKind.ARBEITNOW)))

    assert [p.external_id for p in listing.postings] == ["dev-1", "dev-2"]
    assert not listing.complete
