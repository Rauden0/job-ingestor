from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.posting import Listing, Posting
from job_ingestor.domain.result import Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import (
    Payload,
    Workplace,
    joined_locations,
    parse_list,
    workplace_location,
)


class LeverCategories(Payload):
    location: str | None = None
    allLocations: tuple[str, ...] | None = None


class LeverList(Payload):
    text: str = ""
    content: str = ""


class LeverPosting(Payload):
    id: str
    text: str
    hostedUrl: str
    categories: LeverCategories = LeverCategories()
    workplaceType: str | None = None
    description: str = ""
    lists: tuple[LeverList, ...] = ()
    additional: str = ""


def parse_lever(payload: object, source: Source) -> Result[Listing, ParseFailed]:
    items = parse_list(LeverPosting, payload, source.key)
    if not items:
        return items
    postings = tuple(_posting(item, source) for item in items.value.items)
    return Ok(Listing(postings, complete=items.value.complete))


def _posting(item: LeverPosting, source: Source) -> Posting:
    sections = [f"<h3>{block.text}</h3><ul>{block.content}</ul>" for block in item.lists]
    return Posting(
        external_id=item.id,
        url=item.hostedUrl,
        title=item.text,
        company=source.slug,
        location=_location(item),
        description_html="\n".join([item.description, *sections, item.additional]),
    )


def _location(item: LeverPosting) -> str | None:
    categories = item.categories
    place = joined_locations((categories.location, *(categories.allLocations or ())))
    return workplace_location(place, _workplace(item.workplaceType))


def _workplace(workplace_type: str | None) -> Workplace:
    """Lever's `workplaceType`: onsite, hybrid, remote or unspecified."""
    if workplace_type == "remote":
        return Workplace.REMOTE
    return Workplace.HYBRID if workplace_type == "hybrid" else Workplace.ONSITE
