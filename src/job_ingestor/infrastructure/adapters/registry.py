from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any

from job_ingestor.application.adapter_settings import AdapterCatalog
from job_ingestor.application.ports import SourceAdapter
from job_ingestor.domain.adapter_settings import SettingValues
from job_ingestor.domain.source import SourceKind
from job_ingestor.infrastructure.adapters.arbeitnow import ArbeitnowAdapter, ArbeitnowSettings
from job_ingestor.infrastructure.adapters.ashby import parse_ashby
from job_ingestor.infrastructure.adapters.bamboohr import BambooHrAdapter, BambooHrSettings
from job_ingestor.infrastructure.adapters.breezy import BreezyAdapter
from job_ingestor.infrastructure.adapters.greenhouse import parse_greenhouse
from job_ingestor.infrastructure.adapters.helpers import DataclassType, NoSettings, settings_spec
from job_ingestor.infrastructure.adapters.jobscz import JobsCzAdapter, JobsCzSettings
from job_ingestor.infrastructure.adapters.json_board import (
    FixedApiSettings,
    SlugApiSettings,
    fixed_params,
    json_board,
)
from job_ingestor.infrastructure.adapters.jsonld import JsonLdAdapter
from job_ingestor.infrastructure.adapters.lever import parse_lever
from job_ingestor.infrastructure.adapters.personio import PersonioAdapter, PersonioSettings
from job_ingestor.infrastructure.adapters.pinpoint import parse_pinpoint
from job_ingestor.infrastructure.adapters.recruitee import parse_recruitee
from job_ingestor.infrastructure.adapters.remoteok import parse_remoteok
from job_ingestor.infrastructure.adapters.remotive import parse_remotive, remotive_params
from job_ingestor.infrastructure.adapters.rss import RssAdapter
from job_ingestor.infrastructure.adapters.sitemap import SitemapAdapter, SitemapSettings
from job_ingestor.infrastructure.adapters.smartrecruiters import (
    SmartRecruitersAdapter,
    SmartRecruitersSettings,
)
from job_ingestor.infrastructure.adapters.teamtailor import TeamtailorAdapter, TeamtailorSettings
from job_ingestor.infrastructure.adapters.workable import parse_workable
from job_ingestor.infrastructure.adapters.workday import WorkdayAdapter, WorkdaySettings
from job_ingestor.infrastructure.http import HttpClient


@dataclass(frozen=True, slots=True)
class Blueprint:
    settings_type: type[DataclassType]
    build: Callable[[HttpClient, Any], SourceAdapter]


BLUEPRINTS: Mapping[SourceKind, Blueprint] = {
    SourceKind.GREENHOUSE: Blueprint(
        SlugApiSettings, json_board(parse_greenhouse, fixed_params({"content": "true"}))
    ),
    SourceKind.LEVER: Blueprint(
        SlugApiSettings, json_board(parse_lever, fixed_params({"mode": "json"}))
    ),
    SourceKind.ASHBY: Blueprint(SlugApiSettings, json_board(parse_ashby)),
    SourceKind.WORKDAY: Blueprint(WorkdaySettings, WorkdayAdapter),
    SourceKind.SMARTRECRUITERS: Blueprint(SmartRecruitersSettings, SmartRecruitersAdapter),
    SourceKind.WORKABLE: Blueprint(
        SlugApiSettings, json_board(parse_workable, fixed_params({"details": "true"}))
    ),
    SourceKind.RECRUITEE: Blueprint(SlugApiSettings, json_board(parse_recruitee)),
    SourceKind.PERSONIO: Blueprint(PersonioSettings, PersonioAdapter),
    SourceKind.BAMBOOHR: Blueprint(BambooHrSettings, BambooHrAdapter),
    SourceKind.TEAMTAILOR: Blueprint(TeamtailorSettings, TeamtailorAdapter),
    SourceKind.BREEZY: Blueprint(SlugApiSettings, BreezyAdapter),
    SourceKind.PINPOINT: Blueprint(SlugApiSettings, json_board(parse_pinpoint)),
    SourceKind.JOBSCZ: Blueprint(JobsCzSettings, JobsCzAdapter),
    SourceKind.REMOTIVE: Blueprint(FixedApiSettings, json_board(parse_remotive, remotive_params)),
    SourceKind.REMOTEOK: Blueprint(FixedApiSettings, json_board(parse_remoteok)),
    SourceKind.ARBEITNOW: Blueprint(ArbeitnowSettings, ArbeitnowAdapter),
    SourceKind.RSS: Blueprint(NoSettings, lambda http, _: RssAdapter(http)),
    SourceKind.JSONLD: Blueprint(NoSettings, lambda http, _: JsonLdAdapter(http)),
    SourceKind.SITEMAP: Blueprint(SitemapSettings, SitemapAdapter),
}


class RegistryAdapterFactory:
    def __init__(
        self, http: HttpClient, blueprints: Mapping[SourceKind, Blueprint] = BLUEPRINTS
    ) -> None:
        self._http = http
        self._blueprints = blueprints

    def build(self, kind: SourceKind, settings: SettingValues) -> SourceAdapter | None:
        blueprint = self._blueprints.get(kind)
        if blueprint is None:
            return None
        return blueprint.build(self._http, blueprint.settings_type(**settings))


def adapter_catalog(blueprints: Mapping[SourceKind, Blueprint] = BLUEPRINTS) -> AdapterCatalog:
    return AdapterCatalog(
        {kind: settings_spec(blueprint.settings_type) for kind, blueprint in blueprints.items()}
    )
