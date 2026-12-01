import re
from collections.abc import Awaitable, Callable, Iterable, Iterator
from dataclasses import Field, dataclass, field, fields
from enum import StrEnum
from functools import partial
from typing import Any, ClassVar, Protocol
from xml.etree.ElementTree import Element

from defusedxml import ElementTree
from defusedxml.common import DefusedXmlException
from pydantic import BaseModel, ConfigDict, TypeAdapter, ValidationError

from job_ingestor.application.budget import within_budget
from job_ingestor.domain.adapter_settings import CountSetting, SettingSpec, TemplateSetting
from job_ingestor.domain.errors import FetchFailed, ParseFailed, RateLimited
from job_ingestor.domain.posting import location_matches
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.log import get_logger

_PLACEHOLDERS = "placeholders"
GONE_STATUSES = frozenset({404, 410})
LOCATION_SEPARATOR = "; "

log = get_logger(__name__)


class Payload(BaseModel):
    model_config = ConfigDict(extra="ignore", frozen=True, populate_by_name=True)


def parse_payload[T](model: type[T], payload: object, source: str) -> Result[T, ParseFailed]:
    try:
        return Ok(TypeAdapter(model).validate_python(payload))
    except ValidationError as exc:
        return Err(ParseFailed(source, str(exc)[:500]))


def parse_xml(xml: str, source: str) -> Result[Element, ParseFailed]:
    try:
        return Ok(ElementTree.fromstring(xml))
    except (ElementTree.ParseError, DefusedXmlException) as exc:
        return Err(ParseFailed(source, str(exc)))


def wants_location(source: Source, location: str | None) -> bool:
    """Only for skipping detail requests; CrawlSource filters the finished postings anyway."""
    return location_matches(location, source.settings.location_filter)


def joined_locations(places: Iterable[str | None]) -> str | None:
    """Every location of a posting in one text, so a `location_filter` matches any of them."""
    unique = dict.fromkeys(place.strip() for place in places if place and place.strip())
    return LOCATION_SEPARATOR.join(unique) or None


class Workplace(StrEnum):
    ONSITE = "onsite"
    HYBRID = "hybrid"
    REMOTE = "remote"


def workplace_location(place: str | None, workplace: Workplace) -> str | None:
    """One format for every adapter, so a `location_filter` works the same for all of them:
    `Brno (remote)`, `Brno (hybrid)`, or `Remote`, `Hybrid` without a place."""
    if workplace is Workplace.ONSITE:
        return place
    return f"{place} ({workplace})" if place else workplace.capitalize()


def remote_location(place: str | None, remote: bool | None) -> str | None:
    return workplace_location(place, Workplace.REMOTE if remote else Workplace.ONSITE)


def element_bodies(text: str, tag: str, wanted: Callable[[str], bool]) -> Iterator[str]:
    """Bodies of `<tag ...>...</tag>` whose opening tag passes `wanted`. Found by searching for
    literals only, so unclosed or malformed markup costs linear time; a regex like
    `<tag[^>]*>(.*?)</tag>` retries from every `<tag` to the end of the page."""
    opening = re.compile(rf"<{tag}[\s>/]", re.I)
    closing = re.compile(rf"</{tag}\s*>", re.I)
    position = 0
    while start := opening.search(text, position):
        head_end = text.find(">", start.start())
        end = closing.search(text, head_end) if head_end >= 0 else None
        if end is None:
            return
        if wanted(text[start.start() : head_end + 1]):
            yield text[head_end + 1 : end.start()]
        position = end.end()


class DataclassType(Protocol):
    __dataclass_fields__: ClassVar[dict[str, Any]]


@dataclass(frozen=True, slots=True, kw_only=True)
class NoSettings:
    pass


def template(*allowed_placeholders: str) -> Any:
    return field(metadata={_PLACEHOLDERS: frozenset(allowed_placeholders)})


def settings_spec(settings_type: type[DataclassType]) -> tuple[SettingSpec, ...]:
    return tuple(_spec(setting) for setting in fields(settings_type))


def _spec(setting: Field[Any]) -> SettingSpec:
    if setting.type is int:
        return CountSetting(setting.name)
    return TemplateSetting(setting.name, setting.metadata.get(_PLACEHOLDERS, frozenset()))


@dataclass(frozen=True, slots=True)
class OffsetPage[T]:
    items: tuple[T, ...]
    total: int


@dataclass(frozen=True, slots=True)
class Collected[T]:
    items: tuple[T, ...]
    complete: bool


def parse_items[T](
    model: type[T], items: Iterable[object], source: str
) -> Result[Collected[T], ParseFailed]:
    """Items validated one by one: a malformed item is left out and the result marked
    incomplete, so one bad posting does not fail the whole source. When every item is
    malformed the parse fails, so a changed API shows up as failing, not as an empty listing."""
    validator = TypeAdapter(model)
    parsed: list[T] = []
    problems: list[str] = []
    for item in items:
        try:
            parsed.append(validator.validate_python(item))
        except ValidationError as exc:
            problems.append(str(exc)[:500])
    if problems and not parsed:
        return Err(ParseFailed(source, problems[0]))
    if problems:
        log.warning("%s: left out %d malformed items: %s", source, len(problems), problems[0])
    return Ok(Collected(tuple(parsed), complete=not problems))


def parse_list[T](
    model: type[T], payload: object, source: str
) -> Result[Collected[T], ParseFailed]:
    """A payload that is a list of items, each validated on its own (`parse_items`)."""
    items = parse_payload(tuple[object, ...], payload, source)
    return items.and_then(lambda values: parse_items(model, values, source))


@dataclass(frozen=True, slots=True)
class Batch[T]:
    items: tuple[T, ...]
    last: bool
    # False when the page left out items it could not read, or, with `last`, when the source
    # stopped answering with pages it could not end on (a bot check, a shrunken result set)
    complete: bool = True


async def collect_pages[T, E](
    fetch_page: Callable[[int], Awaitable[Result[Batch[T], E]]], max_pages: int
) -> Result[Collected[T], E]:
    """Pages 0, 1, ... until one says it is the last; cut off by `max_pages` or by the crawl's
    fetch deadline, or with a page that is not complete, the result is incomplete."""
    items: list[T] = []
    complete = True
    for number in range(max_pages):
        page = await within_budget(partial(fetch_page, number))
        if page is None:
            log.warning("fetch deadline reached after %d pages, listing incomplete", number)
            return Ok(Collected(tuple(items), complete=False))
        if not page:
            return page
        items.extend(page.value.items)
        complete = complete and page.value.complete
        if page.value.last:
            return Ok(Collected(tuple(items), complete=complete))
    return Ok(Collected(tuple(items), complete=False))


async def collect_offset_pages[T, E](
    fetch_page: Callable[[int], Awaitable[Result[OffsetPage[T], E]]],
    page_size: int,
    max_pages: int,
) -> Result[Collected[T], E]:
    """A `total` of 0 means the API did not say (Workday reports it on the first page only);
    then a short page is the only sign of the end."""
    known_total = 0

    async def batch(number: int) -> Result[Batch[T], E]:
        nonlocal known_total
        offset = number * page_size
        page = await fetch_page(offset)
        if not page:
            return page
        known_total = known_total or page.value.total
        seen = offset + len(page.value.items)
        short = len(page.value.items) < page_size
        return Ok(Batch(page.value.items, last=short or 0 < known_total <= seen))

    return await collect_pages(batch, max_pages)


async def collect_each[S, T, E](
    items: Iterable[S],
    fetch: Callable[[S], Awaitable[Result[T, E]]],
    *,
    missing_is_failure: bool = False,
) -> Result[Collected[T], E]:
    """One request per item. An item that fails is left out and the result marked incomplete,
    so a posting is never published without its description (that would overwrite the good one
    downstream). An item answering 404 or 410 is gone: the source still lists what it no longer
    has (a sitemap not yet regenerated, an ad removed between list and detail), so it is left
    out and the result stays complete; with `missing_is_failure`, for items that are lists of
    postings themselves, it counts as any other failure. When every item fails the whole fetch
    fails, so a broken source shows up as failing instead of as an empty listing. A 429 stops
    the loop: the rest would hit the same host. At the crawl's fetch deadline the items
    fetched so far are an incomplete result."""
    fetched: list[T] = []
    errors: list[E] = []
    for item in items:
        result = await within_budget(partial(fetch, item))
        if result is None:
            log.warning("fetch deadline reached after %d items, listing incomplete", len(fetched))
            return Ok(Collected(tuple(fetched), complete=False))
        if isinstance(result, Ok):
            fetched.append(result.value)
        elif isinstance(result.error, RateLimited):
            return result
        else:
            errors.append(result.error)
    if errors and not fetched:
        return Err(errors[0])
    failed = errors if missing_is_failure else [e for e in errors if not is_gone(e)]
    if len(failed) < len(errors):
        log.info("left out %d items that are gone (404 or 410)", len(errors) - len(failed))
    return Ok(Collected(tuple(fetched), complete=not failed))


def is_gone(error: object) -> bool:
    return isinstance(error, FetchFailed) and error.status in GONE_STATUSES
