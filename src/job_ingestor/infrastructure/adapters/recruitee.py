from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Payload,
    parse_items,
    parse_payload,
    remote_location,
)


class RecruiteeOffer(Payload):
    id: int
    title: str
    careers_url: str
    location: str | None = None
    remote: bool = False
    company_name: str | None = None
    description: str = ""
    requirements: str = ""


class RecruiteeOffers(Payload):
    offers: tuple[object, ...] = ()


def parse_recruitee(payload: object, source: Source) -> Result[Listing, ParseFailed]:
    board = parse_payload(RecruiteeOffers, payload, source.key)
    if not board:
        return board
    offers = parse_items(RecruiteeOffer, board.value.offers, source.key)
    if not offers:
        return offers
    postings = tuple(_posting(offer, source) for offer in offers.value.items)
    return Ok(Listing(postings, complete=offers.value.complete))


def _posting(offer: RecruiteeOffer, source: Source) -> Posting:
    return Posting(
        external_id=str(offer.id),
        url=offer.careers_url,
        title=offer.title,
        company=offer.company_name or source.slug,
        location=remote_location(offer.location, offer.remote),
        description_html=f"{offer.description}\n{offer.requirements}".strip(),
    )
