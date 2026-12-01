from collections.abc import Callable, Mapping
from dataclasses import dataclass

from job_ingestor.domain.errors import CrawlError, ParseFailed
from job_ingestor.domain.posting import Listing
from job_ingestor.domain.result import Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.adapters.helpers import template
from job_ingestor.infrastructure.http import HttpClient, Params

type ParseBoard = Callable[[object, Source], Result[Listing, ParseFailed]]
type BoardParams = Callable[[Source], Params]


@dataclass(frozen=True, slots=True, kw_only=True)
class SlugApiSettings:
    api_url: str = template("slug")


@dataclass(frozen=True, slots=True, kw_only=True)
class FixedApiSettings:
    api_url: str = template()


type ApiSettings = SlugApiSettings | FixedApiSettings


def fixed_params(params: Mapping[str, str | int]) -> BoardParams:
    return lambda _: params


NO_PARAMS = fixed_params({})


class JsonBoardAdapter:
    """A job board whose whole listing is one JSON document at `api_url`."""

    def __init__(
        self, http: HttpClient, api_url: str, parse: ParseBoard, params: BoardParams
    ) -> None:
        self._http = http
        self._api_url = api_url
        self._parse = parse
        self._params = params

    async def fetch(self, source: Source) -> Result[Listing, CrawlError]:
        url = self._api_url.format(slug=source.slug)
        payload = await self._http.get_json(url, self._params(source))
        return payload.and_then(lambda p: self._parse(p, source))


def json_board(
    parse: ParseBoard, params: BoardParams = NO_PARAMS
) -> Callable[[HttpClient, ApiSettings], JsonBoardAdapter]:
    return lambda http, settings: JsonBoardAdapter(http, settings.api_url, parse, params)
