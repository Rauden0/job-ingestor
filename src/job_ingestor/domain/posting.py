import hashlib
import re
from dataclasses import dataclass

from job_ingestor.domain.patterns import pattern_matches
from job_ingestor.domain.source import SourceKind


@dataclass(frozen=True, slots=True)
class Posting:
    external_id: str
    url: str
    title: str
    company: str
    location: str | None
    description_html: str


@dataclass(frozen=True, slots=True)
class PostingRef:
    """A posting as JobMatcher knows it: its source kind, the key it was published under
    (shared by every source with the same `source_key`) and its id there."""

    kind: SourceKind
    source_key: str
    external_id: str


@dataclass(frozen=True, slots=True)
class Listing:
    postings: tuple[Posting, ...]
    complete: bool
    # ids the source still lists whose postings the adapter did not fetch again, because the
    # crawl already has them
    unchanged: tuple[str, ...] = ()


_SURROGATE_RE = re.compile("[\ud800-\udfff]")


def without_lone_surrogates(text: str) -> str:
    """A surrogate pair becomes the character it encodes, a lone surrogate U+FFFD. Lone ones
    come from JSON (`"\\ud800"`) and cannot be encoded as UTF-8, for a fingerprint, a message
    body or the database."""
    if not _SURROGATE_RE.search(text):
        return text
    return text.encode("utf-16-le", "surrogatepass").decode("utf-16-le", "replace")


_NUL = chr(0)
# Postgres text cannot hold NUL, and a btree index row holds about 2.7 KB: ours on
# (source_id, external_id) and JobMatcher's on its posting key alike.
MAX_EXTERNAL_ID_BYTES = 1024


def _clean(text: str) -> str:
    return without_lone_surrogates(text).replace(_NUL, "")


def sanitized(posting: Posting) -> Posting:
    """Text every store and message body accepts. The id is not changed beyond lone
    surrogates: an id that is still not storable drops the posting (`storable_id`)."""
    location = posting.location
    return Posting(
        external_id=without_lone_surrogates(posting.external_id),
        url=_clean(posting.url),
        title=_clean(posting.title),
        company=_clean(posting.company),
        location=None if location is None else _clean(location),
        description_html=_clean(posting.description_html),
    )


def storable_id(posting: Posting) -> bool:
    external_id = posting.external_id
    return _NUL not in external_id and len(external_id.encode()) <= MAX_EXTERNAL_ID_BYTES


def fingerprint(posting: Posting) -> str:
    normalized = " ".join(
        f"{posting.title}\n{posting.company}\n{posting.location or ''}\n{posting.url}\n"
        f"{posting.description_html}".split()
    )
    return hashlib.sha256(normalized.encode()).hexdigest()


def location_matches(location: str | None, pattern: str | None) -> bool:
    if pattern is None:
        return True
    if not location:
        return False
    return pattern_matches(pattern, location, ignore_case=True)


def filter_by_location(postings: tuple[Posting, ...], pattern: str | None) -> tuple[Posting, ...]:
    return tuple(p for p in postings if location_matches(p.location, pattern))


_WEB_URL_RE = re.compile(r"^https?://[^\s/?#]+", re.I)


def has_web_url(posting: Posting) -> bool:
    return bool(_WEB_URL_RE.match(posting.url))


def drop_non_web_urls(postings: tuple[Posting, ...]) -> tuple[Posting, ...]:
    return tuple(p for p in postings if has_web_url(p))


def deduplicate(postings: tuple[Posting, ...]) -> tuple[Posting, ...]:
    return tuple({p.external_id: p for p in postings}.values())


def changed_postings(postings: tuple[Posting, ...], known: dict[str, str]) -> tuple[Posting, ...]:
    return tuple(p for p in postings if known.get(p.external_id) != fingerprint(p))
