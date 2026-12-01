from pathlib import Path

import httpx

from job_ingestor.domain.source import SourceDraft, SourceKind
from job_ingestor.entrypoints.seed import parse_seed
from tests.unit.adapters.fixtures import json_fixture
from tests.unit.adapters.support import listing_of, make_source, seeded_adapter

SEED_FILE = Path(__file__).parents[3] / "sources.yaml"


def seeded(kind: SourceKind, slug: str) -> SourceDraft:
    drafts = parse_seed(SEED_FILE.read_text(encoding="utf-8"))
    assert drafts, drafts
    matching = [d for d in drafts.value if (d.kind, d.slug) == (kind, slug)]
    assert matching, f"no {kind} source {slug!r} in sources.yaml"
    return matching[0]


def test_remotive_seed_asks_for_a_category_remotive_lists() -> None:
    """R-23: the seed asked for `software-dev`; Remotive's category slug is
    `software-development` (its categories endpoint, November 2026)."""
    categories = json_fixture("remotive_categories.json")
    assert isinstance(categories, dict)
    slugs = {category["slug"] for category in categories["jobs"]}
    draft = seeded(SourceKind.REMOTIVE, "remotive-software-dev")
    assert draft.settings.category in slugs


async def test_sap_seed_keeps_the_czech_postings_of_its_smartrecruiters_board() -> None:
    """R-23: jobs.sap.com's sitemap lists `/en/jobs/{id}/{title}/`, so the seeded
    `url_pattern` `/job/(Prague|Brno)` matched nothing; the postings live on SmartRecruiters."""
    draft = seeded(SourceKind.SMARTRECRUITERS, "SAPITBusinessSysteme")
    details: list[str] = []

    def board(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/postings"):
            return httpx.Response(200, json=json_fixture("smartrecruiters_sap.json"))
        details.append(request.url.path.rsplit("/", 1)[-1])
        return httpx.Response(200, json=json_fixture("smartrecruiters_sap_detail.json"))

    source = make_source(draft.kind, draft.slug, draft.settings)
    listing = listing_of(await seeded_adapter(board, draft.kind).fetch(source))

    assert details == ["744000164249159", "744000164058979", "744000164019039"]
    assert [p.location for p in listing.postings] == ["Brno, cz", "Prague, cz", "Prague, cz"]
    assert listing.postings[0].company == "SAP IT Business Systeme"
    assert listing.complete


def test_no_seed_crawls_the_google_careers_sitemap() -> None:
    """R-23: Google's job pages carry no JSON-LD, so a sitemap source finds no postings there."""
    drafts = parse_seed(SEED_FILE.read_text(encoding="utf-8"))
    assert drafts
    assert not [d for d in drafts.value if "google.com" in (d.settings.sitemap_url or "")]
