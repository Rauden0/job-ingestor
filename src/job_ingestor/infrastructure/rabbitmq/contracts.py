from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import datetime

from job_ingestor.domain.errors import ParseFailed
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import SourceKind
from job_ingestor.infrastructure.rabbitmq.messages import (
    JOB_DISCOVERED,
    SCHEMA_VERSION,
    SOURCE_CRAWLED,
    json_object,
)

type Check = Callable[[object], bool]

MAX_EVENT_ID_CHARS = 200


def _string(value: object) -> bool:
    return isinstance(value, str)


def _optional_string(value: object) -> bool:
    return value is None or isinstance(value, str)


def _schema_version(value: object) -> bool:
    return value == SCHEMA_VERSION and not isinstance(value, bool)


def _event_id(value: object) -> bool:
    return value is None or (isinstance(value, str) and len(value) <= MAX_EVENT_ID_CHARS)


def _crawled_at(value: object) -> bool:
    if value is None:
        return True
    if not isinstance(value, str):
        return False
    try:
        return datetime.fromisoformat(value).tzinfo is not None
    except ValueError:
        return False


def _kind(value: object) -> bool:
    return isinstance(value, str) and value in SourceKind


def _web_url(value: object) -> bool:
    return isinstance(value, str) and value.lower().startswith(("http://", "https://"))


def _strings(value: object) -> bool:
    return isinstance(value, list) and all(isinstance(item, str) for item in value)


def _boolean(value: object) -> bool:
    return isinstance(value, bool)


@dataclass(frozen=True, slots=True)
class Contract:
    """The fields of one event body as JobMatcher's contract (`contracts/`) defines them,
    held to what this service publishes: a known kind, the current schema version, an
    http(s) url. Fields the contract does not know are refused."""

    name: str
    fields: Mapping[str, Check]
    required: frozenset[str]

    def check(self, body: bytes) -> Result[bytes, ParseFailed]:
        data = json_object(self.name, body)
        if not data:
            return Err(data.error)
        missing = sorted(self.required - data.value.keys())
        unknown = sorted(data.value.keys() - self.fields.keys())
        invalid = sorted(
            k for k, v in data.value.items() if k in self.fields and not self.fields[k](v)
        )
        problems = [
            f"{label}: {', '.join(names)}"
            for label, names in (("missing", missing), ("unknown", unknown), ("invalid", invalid))
            if names
        ]
        if problems:
            return Err(ParseFailed(self.name, "; ".join(problems)))
        return Ok(body)


_ENVELOPE: dict[str, Check] = {
    "schema_version": _schema_version,
    "event_id": _event_id,
    "crawled_at": _crawled_at,
}

JOB_DISCOVERED_CONTRACT = Contract(
    JOB_DISCOVERED,
    {
        **_ENVELOPE,
        "kind": _kind,
        "company": _string,
        "source": _optional_string,
        "external_id": _string,
        "url": _web_url,
        "title": _string,
        "location": _optional_string,
        "description_html": _string,
    },
    frozenset({"kind", "company", "external_id", "url", "title", "location", "description_html"}),
)

SOURCE_CRAWLED_CONTRACT = Contract(
    SOURCE_CRAWLED,
    {
        **_ENVELOPE,
        "kind": _kind,
        "source": _string,
        "scope": _optional_string,
        "external_ids": _strings,
        "complete": _boolean,
    },
    frozenset({"kind", "source", "external_ids", "complete"}),
)
