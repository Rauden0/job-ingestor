from dataclasses import dataclass

import yaml
from pydantic import ValidationError

from job_ingestor.application.sources import RegisterError, RegisterSource
from job_ingestor.domain.errors import InvalidSourceConfig
from job_ingestor.domain.result import Err, Ok, Result, partition
from job_ingestor.domain.source import Source, SourceDraft
from job_ingestor.entrypoints.schemas import SourceIn


@dataclass(frozen=True, slots=True)
class SeedReport:
    registered: tuple[Source, ...]
    skipped: tuple[RegisterError, ...]


def parse_seed(text: str) -> Result[tuple[SourceDraft, ...], InvalidSourceConfig]:
    try:
        data = yaml.safe_load(text) or {}
    except yaml.YAMLError as exc:
        return Err(InvalidSourceConfig("seed", str(exc)))
    entries = data.get("sources", []) if isinstance(data, dict) else None
    if not isinstance(entries, list):
        return Err(InvalidSourceConfig("sources", "expected a list"))
    try:
        return Ok(tuple(SourceIn.model_validate(entry).to_domain() for entry in entries))
    except ValidationError as exc:
        return Err(InvalidSourceConfig("sources", str(exc)[:500]))


async def seed(register: RegisterSource, drafts: tuple[SourceDraft, ...]) -> SeedReport:
    results = [await register.execute(draft) for draft in drafts]
    registered, skipped = partition(results)
    return SeedReport(registered, skipped)
