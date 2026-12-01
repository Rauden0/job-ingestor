import json
import uuid
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TypeGuard

from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.events import CrawlCompleted, CrawlRequested
from job_ingestor.domain.posting import Posting, PostingRef
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import Source, SourceKind

JOBS_EXCHANGE = "jobs"
INGESTOR_EXCHANGE = "ingestor"
JOB_DISCOVERED = "job.discovered"
SOURCE_CRAWLED = "source.crawled"
CRAWL_REQUESTED = "crawl.requested"
CRAWL_REQUESTED_QUEUE = "ingestor.crawl.requested"
INGESTOR_RETRY_EXCHANGE = "ingestor.retry"
REPEATER_POSTINGS_QUEUE = "repeater.job.discovered"
REPEATER_LISTINGS_QUEUE = "repeater.source.crawled"
REPEATER_RETRY_EXCHANGE = "repeater.retry"
# Version of the job.discovered / source.crawled contract (`contracts/`).
SCHEMA_VERSION = 1


@dataclass(frozen=True, slots=True)
class OutgoingMessage:
    routing_key: str
    body: bytes
    message_id: str | None = field(default=None, kw_only=True)


def job_discovered(source: Source, posting: Posting, crawled_at: datetime) -> OutgoingMessage:
    event_id = new_event_id()
    body = {
        **_envelope(event_id, crawled_at),
        "kind": source.kind.value,
        "company": posting.company,
        "source": source.key,
        "external_id": posting.external_id,
        "url": posting.url,
        "title": posting.title,
        "location": posting.location,
        "description_html": posting.description_html,
    }
    return OutgoingMessage(JOB_DISCOVERED, _encode(body), message_id=event_id)


def source_crawled(event: CrawlCompleted) -> OutgoingMessage:
    event_id = new_event_id()
    body = {
        **_envelope(event_id, event.crawled_at),
        "kind": event.source_kind.value,
        "source": event.source_key,
        "scope": event.scope,
        "external_ids": list(event.external_ids),
        "complete": event.complete,
    }
    return OutgoingMessage(SOURCE_CRAWLED, _encode(body), message_id=event_id)


def new_event_id() -> str:
    return str(uuid.uuid4())


def _envelope(event_id: str, crawled_at: datetime) -> dict[str, object]:
    return {
        "schema_version": SCHEMA_VERSION,
        "event_id": event_id,
        "crawled_at": crawled_at.astimezone(UTC).isoformat(),
    }


def retry_queue(queue: str, attempt: int) -> str:
    return f"{queue}.retry.{attempt}"


def retry_key(queue: str, attempt: int) -> str:
    return f"{queue}.{attempt}"


def dead_letter_queue(queue: str) -> str:
    return f"{queue}.dlq"


def crawl_requested(event: CrawlRequested) -> OutgoingMessage:
    body: dict[str, object] = {"source_id": event.source_id, "lease_token": event.lease_token}
    if event.requested_at is not None:
        body["requested_at"] = event.requested_at.astimezone(UTC).isoformat()
    return OutgoingMessage(CRAWL_REQUESTED, _encode(body))


def parse_crawl_requested(body: bytes) -> Result[CrawlRequested, ParseFailed]:
    """A request from before lease tokens has none and counts as token 0."""
    data = json_object(CRAWL_REQUESTED, body)
    if not data:
        return data
    source_id, lease_token = data.value.get("source_id"), data.value.get("lease_token", 0)
    if not (_is_int(source_id) and _is_int(lease_token)):
        return Err(ParseFailed(CRAWL_REQUESTED, "source_id and lease_token must be integers"))
    requested_at = _aware_datetime(data.value.get("requested_at"))
    if not requested_at:
        return Err(ParseFailed(CRAWL_REQUESTED, requested_at.error))
    return Ok(CrawlRequested(source_id, lease_token, requested_at.value))


def _is_int(value: object) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


def _aware_datetime(value: object) -> Result[datetime | None, str]:
    if value is None:
        return Ok(None)
    if not isinstance(value, str):
        return Err("requested_at must be an ISO 8601 string")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return Err(f"requested_at is not an ISO 8601 time: {value[:40]!r}")
    if parsed.tzinfo is None:
        return Err("requested_at has no time zone")
    return Ok(parsed)


def parse_job_discovered(body: bytes) -> Result[PostingRef, ParseFailed]:
    """The posting a (decoded) `job.discovered` body is about."""
    data = json_object(JOB_DISCOVERED, body)
    if not data:
        return data
    kind, source, external_id = (data.value.get(k) for k in ("kind", "source", "external_id"))
    if not (isinstance(kind, str) and isinstance(source, str) and isinstance(external_id, str)):
        return Err(ParseFailed(JOB_DISCOVERED, "kind, source and external_id must be strings"))
    if kind not in SourceKind:
        return Err(ParseFailed(JOB_DISCOVERED, f"unknown kind {kind!r}"))
    return Ok(PostingRef(SourceKind(kind), source, external_id))


def json_object(name: str, body: bytes) -> Result[dict[str, object], ParseFailed]:
    try:
        data = json.loads(body)
    except (json.JSONDecodeError, UnicodeDecodeError, RecursionError) as exc:
        return Err(ParseFailed(name, f"{type(exc).__name__}: {exc}"))
    if not isinstance(data, dict):
        return Err(ParseFailed(name, "not a JSON object"))
    return Ok(data)


def _encode(body: Mapping[str, object]) -> bytes:
    return json.dumps(body, ensure_ascii=False).encode()
