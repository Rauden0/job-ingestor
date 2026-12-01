import json
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from jsonschema import Draft202012Validator

from job_ingestor.domain.events import CrawlCompleted
from job_ingestor.domain.posting import Posting
from job_ingestor.domain.result import Err, Ok
from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.infrastructure.rabbitmq.contracts import (
    JOB_DISCOVERED_CONTRACT,
    SOURCE_CRAWLED_CONTRACT,
    Contract,
)
from job_ingestor.infrastructure.rabbitmq.messages import job_discovered, source_crawled
from tests.unit.adapters.support import make_source
from tests.unit.fakes import NOW

CONTRACTS = Path(__file__).parents[3] / "contracts"


def schema(name: str) -> dict[str, Any]:
    loaded: dict[str, Any] = json.loads((CONTRACTS / f"{name}.json").read_text())
    return loaded


def assert_conforms(name: str, body: dict[str, Any]) -> None:
    contract = schema(name)
    Draft202012Validator.check_schema(contract)
    errors = [error.message for error in Draft202012Validator(contract).iter_errors(body)]
    assert errors == []
    assert set(body) <= set(contract["properties"]), "fields JobMatcher does not know"
    assert datetime.fromisoformat(body["crawled_at"]).utcoffset() == timedelta(0)


@pytest.mark.parametrize(
    ("kind", "settings", "location"),
    [
        (SourceKind.GREENHOUSE, SourceSettings(), "Brno"),
        (SourceKind.JOBSCZ, SourceSettings(source_key="jobs.cz"), None),
    ],
)
def test_job_discovered_conforms_to_jobmatcher_contract(
    kind: SourceKind, settings: SourceSettings, location: str | None
) -> None:
    posting = Posting("7", "https://x/7", "Dev", "Employer", location, "<p>x</p>")
    message = job_discovered(make_source(kind, settings=settings), posting, NOW)
    body = json.loads(message.body)

    assert_conforms("job.discovered", body)
    assert set(schema("job.discovered")["required"]) <= set(body)
    assert body["schema_version"] == 1


@pytest.mark.parametrize("external_ids", [(), ("1", "2")])
def test_source_crawled_conforms_to_jobmatcher_contract(external_ids: tuple[str, ...]) -> None:
    event = CrawlCompleted(SourceKind.LEVER, "acme", "acme", external_ids, True, NOW)
    body = json.loads(source_crawled(event).body)

    assert_conforms("source.crawled", body)
    assert body["schema_version"] == 1


def test_sources_sharing_a_key_send_listings_of_their_own_scope() -> None:
    """All jobs.cz searches share `source: jobs.cz`; the scope tells their listings apart, so
    one complete search no longer closes what the other searches found."""
    bodies = [
        json.loads(
            source_crawled(
                CrawlCompleted(SourceKind.JOBSCZ, "jobs.cz", slug, ("1",), True, NOW)
            ).body
        )
        for slug in ("lekar-brno", "all-praha")
    ]

    for body in bodies:
        assert_conforms("source.crawled", body)
    assert {body["source"] for body in bodies} == {"jobs.cz"}
    assert [body["scope"] for body in bodies] == ["lekar-brno", "all-praha"]
    assert schema("source.crawled")["properties"]["scope"]["anyOf"][0] == {"type": "string"}
    assert "scope" not in schema("source.crawled")["required"]


def test_contracts_reject_a_body_without_required_fields() -> None:
    contract = schema("job.discovered")
    assert list(Draft202012Validator(contract).iter_errors({"kind": "lever"}))


@pytest.mark.parametrize(
    ("contract", "name"),
    [(JOB_DISCOVERED_CONTRACT, "job.discovered"), (SOURCE_CRAWLED_CONTRACT, "source.crawled")],
)
def test_repeater_checks_the_fields_of_jobmatchers_contract(contract: Contract, name: str) -> None:
    assert set(contract.fields) == set(schema(name)["properties"])
    assert contract.required == frozenset(schema(name)["required"])


def test_bodies_this_service_publishes_pass_the_repeater_check() -> None:
    posting = Posting("7", "https://x/7", "Dev", "Employer", None, "<p>x</p>")
    for kind, settings in (
        (SourceKind.GREENHOUSE, SourceSettings()),
        (SourceKind.JOBSCZ, SourceSettings(source_key="jobs.cz")),
    ):
        body = job_discovered(make_source(kind, settings=settings), posting, NOW).body
        assert JOB_DISCOVERED_CONTRACT.check(body) == Ok(body)
    event = CrawlCompleted(SourceKind.LEVER, "acme", "acme", ("1", "2"), False, NOW)
    listing = source_crawled(event).body
    assert SOURCE_CRAWLED_CONTRACT.check(listing) == Ok(listing)


def valid_posting() -> dict[str, Any]:
    posting = Posting("7", "https://x/7", "Dev", "Employer", "Brno", "<p>x</p>")
    body: dict[str, Any] = json.loads(
        job_discovered(make_source(SourceKind.LEVER), posting, NOW).body
    )
    return body


@pytest.mark.parametrize(
    ("change", "problem"),
    [
        ({"title": None}, "invalid: title"),
        ({"kind": "myspace"}, "invalid: kind"),
        ({"schema_version": 2}, "invalid: schema_version"),
        ({"schema_version": True}, "invalid: schema_version"),
        ({"url": "javascript:alert(1)"}, "invalid: url"),
        ({"crawled_at": "2026-11-25T12:00:00"}, "invalid: crawled_at"),
        ({"crawled_at": "yesterday"}, "invalid: crawled_at"),
        ({"event_id": "x" * 201}, "invalid: event_id"),
        ({"location": 5}, "invalid: location"),
        ({"priority": "high"}, "unknown: priority"),
    ],
)
def test_repeater_refuses_a_posting_that_breaks_the_contract(
    change: dict[str, Any], problem: str
) -> None:
    body = json.dumps({**valid_posting(), **change}).encode()
    result = JOB_DISCOVERED_CONTRACT.check(body)
    assert isinstance(result, Err)
    assert problem in result.error.reason


def test_repeater_refuses_bodies_the_contract_schema_refuses() -> None:
    contract = Draft202012Validator(schema("source.crawled"))
    for broken in (
        {"kind": "lever", "source": "acme", "external_ids": "1", "complete": True},
        {"kind": "lever", "source": "acme", "external_ids": [1], "complete": True},
        {"kind": "lever", "source": "acme", "external_ids": [], "complete": "yes"},
        {"kind": "lever", "external_ids": [], "complete": True},
    ):
        assert list(contract.iter_errors(broken))
        assert isinstance(SOURCE_CRAWLED_CONTRACT.check(json.dumps(broken).encode()), Err)


@pytest.mark.parametrize("body", [b"not json", b"[]", b'"x"', b"[" * 100_000])
def test_repeater_refuses_a_body_that_is_not_a_json_object(body: bytes) -> None:
    assert isinstance(JOB_DISCOVERED_CONTRACT.check(body), Err)
