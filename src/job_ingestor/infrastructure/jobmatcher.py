import httpx

from job_ingestor.domain.errors import (
    DeliveryError,
    DeliveryFailed,
    DeliveryRejected,
    DeliveryUnauthorized,
    ProbeError,
)
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.infrastructure.http import HTTP_ERRORS, USER_AGENT, parse_retry_after
from job_ingestor.log import get_logger

POSTINGS_PATH = "/ingest/postings"
LISTINGS_PATH = "/ingest/listings"
# Checks the ingest token like the POSTs and answers 200 only while JobMatcher's database and
# embedder are up, so it fails whenever ingesting would; /healthz only says the process runs.
READY_PATH = "/ingest/ready"
TOKEN_HEADER = "X-Ingest-Token"
# The only answers that blame the event: sent again, it would fail the same way.
REJECTED_STATUSES = frozenset({400, 413, 422})
# A wrong or missing ingest token is our deployment's fault, never the event's: forwarding
# stops until JobMatcher accepts the token again.
UNAUTHORIZED_STATUSES = frozenset({401, 403})
SNIPPET_CHARS = 300

log = get_logger(__name__)


class JobMatcherClient:
    def __init__(self, client: httpx.AsyncClient, probe_timeout_s: float) -> None:
        self._client = client
        self._probe_timeout_s = probe_timeout_s

    async def send(self, path: str, body: bytes) -> Result[None, DeliveryError]:
        try:
            response = await self._client.post(
                path, content=body, headers={"Content-Type": "application/json"}
            )
        except HTTP_ERRORS as exc:
            reason = _describe(exc)
            log.warning("JobMatcher POST %s failed: %s", path, reason)
            return Err(DeliveryFailed(None, reason))
        if response.is_success:
            log.debug("JobMatcher POST %s -> %d", path, response.status_code)
            return Ok(None)
        log.warning("JobMatcher POST %s -> %d: %s", path, response.status_code, _snippet(response))
        return Err(classify(response))

    async def ready(self) -> Result[None, ProbeError]:
        try:
            response = await self._client.get(READY_PATH, timeout=self._probe_timeout_s)
        except HTTP_ERRORS as exc:
            return Err(DeliveryFailed(None, _describe(exc)))
        if response.status_code == 200:
            return Ok(None)
        return Err(_not_delivered(response))


def classify(response: httpx.Response) -> DeliveryError:
    """Every answer other than 400, 413 and 422 is JobMatcher's or our deployment's problem,
    not the event's (404 is a wrong JOBMATCHER_URL, 409 a race on its side)."""
    if response.status_code in REJECTED_STATUSES:
        return DeliveryRejected(response.status_code, _snippet(response))
    return _not_delivered(response)


def _not_delivered(response: httpx.Response) -> ProbeError:
    status = response.status_code
    if status in UNAUTHORIZED_STATUSES:
        return DeliveryUnauthorized(status, _snippet(response))
    return DeliveryFailed(status, _snippet(response), parse_retry_after(response.headers))


def build_jobmatcher_http(
    base_url: str,
    timeout_s: float,
    ingest_token: str | None,
    transport: httpx.AsyncBaseTransport | None = None,
) -> httpx.AsyncClient:
    headers = {"User-Agent": USER_AGENT}
    if ingest_token:
        headers[TOKEN_HEADER] = ingest_token
    return httpx.AsyncClient(
        base_url=base_url, timeout=timeout_s, headers=headers, transport=transport
    )


def _snippet(response: httpx.Response) -> str:
    return response.text[:SNIPPET_CHARS].strip() or "<empty body>"


def _describe(exc: Exception) -> str:
    return f"{type(exc).__name__}: {exc}"[:SNIPPET_CHARS]
