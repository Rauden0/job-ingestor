from collections.abc import Callable

import httpx
import pytest

from job_ingestor.domain.errors import DeliveryFailed, DeliveryRejected, DeliveryUnauthorized
from job_ingestor.domain.result import Err, Ok
from job_ingestor.infrastructure.jobmatcher import (
    POSTINGS_PATH,
    JobMatcherClient,
    build_jobmatcher_http,
)

type Handler = Callable[[httpx.Request], httpx.Response]


def client_with(handler: Handler, token: str | None = None) -> JobMatcherClient:
    return JobMatcherClient(
        build_jobmatcher_http("http://matcher", 5.0, token, httpx.MockTransport(handler)),
        probe_timeout_s=10.0,
    )


def answering(status: int, text: str = "", headers: dict[str, str] | None = None) -> Handler:
    return lambda request: httpx.Response(status, text=text, headers=headers)


async def test_send_posts_plain_json_with_token() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"job_id": 1, "changed": True})

    result = await client_with(handler, token="secret").send(POSTINGS_PATH, b'{"a": 1}')

    assert result == Ok(None)
    [request] = seen
    assert str(request.url) == "http://matcher/ingest/postings"
    assert request.method == "POST"
    assert request.content == b'{"a": 1}'
    assert request.headers["content-type"] == "application/json"
    assert request.headers["x-ingest-token"] == "secret"


async def test_send_omits_token_when_not_configured() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200)

    await client_with(handler).send(POSTINGS_PATH, b"{}")

    assert "x-ingest-token" not in seen[0].headers


@pytest.mark.parametrize("status", [400, 413, 422])
async def test_client_errors_are_rejected_permanently(status: int) -> None:
    result = await client_with(answering(status, '{"detail": "bad posting"}')).send(
        POSTINGS_PATH, b"{}"
    )
    assert result == Err(DeliveryRejected(status, '{"detail": "bad posting"}'))


@pytest.mark.parametrize(
    "status", [302, 404, 405, 408, 409, 410, 415, 425, 429, 500, 502, 503, 504]
)
async def test_every_other_status_fails_for_retry(status: int) -> None:
    result = await client_with(answering(status, "indexing failed")).send(POSTINGS_PATH, b"{}")
    assert result == Err(DeliveryFailed(status, "indexing failed"))


@pytest.mark.parametrize("status", [401, 403])
async def test_refused_token_is_unauthorized(status: int) -> None:
    result = await client_with(answering(status, "bad token")).send(POSTINGS_PATH, b"{}")
    assert result == Err(DeliveryUnauthorized(status, "bad token"))


async def test_failure_carries_retry_after() -> None:
    handler = answering(503, "busy", {"Retry-After": "120"})
    result = await client_with(handler).send(POSTINGS_PATH, b"{}")
    assert result == Err(DeliveryFailed(503, "busy", 120.0))


async def test_connection_error_fails_for_retry() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused")

    result = await client_with(handler).send(POSTINGS_PATH, b"{}")

    assert isinstance(result, Err)
    assert isinstance(result.error, DeliveryFailed)
    assert result.error.status is None
    assert "ConnectError" in result.error.reason


async def test_timeout_fails_for_retry() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("too slow")

    result = await client_with(handler).send(POSTINGS_PATH, b"{}")

    assert isinstance(result, Err) and isinstance(result.error, DeliveryFailed)


async def test_non_success_answer_is_logged_with_body(caplog: pytest.LogCaptureFixture) -> None:
    await client_with(answering(422, "title missing")).send(POSTINGS_PATH, b"{}")
    assert "422" in caplog.text
    assert "title missing" in caplog.text


async def test_ready_probes_ingest_ready_with_the_token() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, json={"status": "ready"})

    assert await client_with(handler, token="secret").ready() == Ok(None)

    [request] = seen
    assert request.method == "GET"
    assert str(request.url) == "http://matcher/ingest/ready"
    assert request.headers["x-ingest-token"] == "secret"


async def test_ready_only_on_200() -> None:
    assert await client_with(answering(200)).ready() == Ok(None)
    assert await client_with(answering(204)).ready() == Err(DeliveryFailed(204, "<empty body>"))


async def test_not_ready_carries_retry_after() -> None:
    handler = answering(503, "embedder down", {"Retry-After": "30"})
    assert await client_with(handler).ready() == Err(DeliveryFailed(503, "embedder down", 30.0))


@pytest.mark.parametrize("status", [401, 403])
async def test_ready_with_a_refused_token_is_unauthorized(status: int) -> None:
    result = await client_with(answering(status, "bad token")).ready()
    assert result == Err(DeliveryUnauthorized(status, "bad token"))


@pytest.mark.parametrize("status", [400, 404, 422])
async def test_any_other_probe_answer_is_not_ready(status: int) -> None:
    """A 404 is a JobMatcher without /ingest/ready, or a wrong JOBMATCHER_URL."""
    result = await client_with(answering(status, "nope")).ready()
    assert result == Err(DeliveryFailed(status, "nope"))


async def test_ready_fails_when_unreachable() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("down")

    result = await client_with(handler).ready()

    assert isinstance(result, Err) and isinstance(result.error, DeliveryFailed)
    assert result.error.status is None
