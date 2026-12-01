import asyncio
import gzip
import time
import tracemalloc
import zlib
from collections.abc import AsyncIterator, Callable, Iterable, Iterator
from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
import pytest

from job_ingestor.domain.errors import FetchFailed, RateLimited, StorageFailed
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.infrastructure import http
from job_ingestor.infrastructure.http import (
    FetchLimits,
    HostThrottle,
    SystemResolver,
    UrlGuard,
    is_public_address,
    parse_retry_after,
)
from tests.unit.adapters.support import http_client
from tests.unit.fakes import PublicResolver


async def test_get_json_returns_payload() -> None:
    client = http_client(lambda request: httpx.Response(200, json={"a": 1}))
    assert await client.get_json("https://x.io/a") == Ok({"a": 1})


async def test_get_json_maps_429_to_rate_limited_with_retry_after() -> None:
    client = http_client(lambda r: httpx.Response(429, headers={"retry-after": "12"}))
    assert await client.get_json("https://x.io/a") == Err(RateLimited("https://x.io/a", 12.0))


async def test_get_json_maps_error_status_to_fetch_failed() -> None:
    client = http_client(lambda r: httpx.Response(404, text="missing"))
    assert await client.get_json("https://x.io/a") == Err(
        FetchFailed("https://x.io/a", 404, "missing")
    )


async def test_get_json_reports_invalid_json() -> None:
    client = http_client(lambda r: httpx.Response(200, text="<html>"))
    result = await client.get_json("https://x.io/a")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "invalid json" in result.error.reason


async def test_get_json_reports_too_deeply_nested_json() -> None:
    client = http_client(lambda r: httpx.Response(200, text="[" * 200_000))
    result = await client.get_json("https://x.io/a")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "invalid json" in result.error.reason


async def test_transport_error_becomes_fetch_failed() -> None:
    def boom(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("refused", request=request)

    result = await http_client(boom).get_json("https://x.io/a")
    assert isinstance(result, Err)
    assert result.error == FetchFailed("https://x.io/a", None, "ConnectError: refused")


async def test_get_page_returns_final_url_after_redirect() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/old":
            return httpx.Response(302, headers={"location": "https://x.io/new"})
        return httpx.Response(200, text="page")

    result = await http_client(handler).get_page("https://x.io/old")
    assert result and result.value.url == "https://x.io/new"
    assert result.value.text == "page"


async def test_malformed_url_is_a_fetch_failure() -> None:
    client = http_client(lambda r: httpx.Response(200))
    result = await client.get_page("http://[::1/jobs")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert result.error.reason.startswith("InvalidURL")


def _private(host: str, address: str) -> UrlGuard:
    return UrlGuard(PublicResolver({host: (address,)}))


@pytest.mark.parametrize(
    "address",
    ["127.0.0.1", "10.0.0.5", "169.254.169.254", "100.64.0.1", "0.0.0.0", "::1", "fd00::1"]
    + ["::ffff:127.0.0.1", "224.0.1.1", "not-an-ip"]
    + ["64:ff9b::a9fe:a9fe", "64:ff9b::10.0.0.1", "64:ff9b::7f00:1", "64:ff9b:1::808:808"]
    + ["::127.0.0.1", "::a9fe:a9fe", "::10.0.0.1", "2002:a9fe:a9fe::1", "2002:7f00:1::"],
)
def test_non_public_addresses_are_rejected(address: str) -> None:
    assert not is_public_address(address)


def test_public_addresses_are_accepted() -> None:
    assert is_public_address("93.184.216.34")
    assert is_public_address("2606:2800:220:1:248:1893:25c8:1946")
    assert is_public_address("64:ff9b::808:808")


async def test_guard_refuses_host_resolving_to_private_address() -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))
        return httpx.Response(200, text="secret")

    client = http_client(handler, guard=_private("metadata.internal", "169.254.169.254"))
    result = await client.get_page("http://metadata.internal/latest")

    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert result.error.reason.startswith("refused:")
    assert sent == []


async def test_guard_refuses_ip_literal_and_other_schemes() -> None:
    guard = UrlGuard(SystemResolver())
    assert await guard.refusal(httpx.URL("http://127.0.0.1:15672/api")) is not None
    assert await guard.refusal(httpx.URL("http://[::1]/")) is not None
    assert await guard.refusal(httpx.URL("file:///etc/passwd")) is not None
    assert await guard.refusal(httpx.URL("ftp://example.com/x")) is not None


async def test_guard_allows_private_hosts_when_configured_but_not_other_schemes() -> None:
    guard = UrlGuard(SystemResolver(), allow_private=True)
    assert await guard.refusal(httpx.URL("http://127.0.0.1/")) is None
    assert await guard.refusal(httpx.URL("file:///etc/passwd")) is not None


async def test_guard_refuses_unresolvable_host() -> None:
    class Failing:
        async def addresses(self, host: str, port: int) -> tuple[str, ...]:
            raise OSError("no such host")

    refusal = await UrlGuard(Failing()).refusal(httpx.URL("https://nowhere.example/"))
    assert refusal is not None and "cannot resolve" in refusal


async def test_redirect_to_private_address_is_not_followed() -> None:
    sent: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(str(request.url))
        if request.url.host == "x.io":
            return httpx.Response(302, headers={"location": "http://internal.lan/admin"})
        return httpx.Response(200, text="secret")

    client = http_client(handler, guard=_private("internal.lan", "192.168.1.10"))
    result = await client.get_page("https://x.io/jobs")

    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert result.error.url == "http://internal.lan/admin"
    assert sent == ["https://x.io/jobs"]


async def test_redirect_loop_stops() -> None:
    client = http_client(
        lambda r: httpx.Response(302, headers={"location": "https://x.io/again"}),
        limits=FetchLimits(max_redirects=2),
    )
    result = await client.get_page("https://x.io/start")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert result.error.reason == "too many redirects"


async def test_response_over_size_limit_is_a_fetch_failure() -> None:
    client = http_client(
        lambda r: httpx.Response(200, content=b"x" * 5000), limits=FetchLimits(max_bytes=4096)
    )
    result = await client.get_page("https://x.io/big")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "larger than 4096" in result.error.reason


class _Chunks(httpx.AsyncByteStream):
    def __init__(self, chunks: Iterable[bytes]) -> None:
        self._chunks = chunks

    async def __aiter__(self) -> AsyncIterator[bytes]:
        for chunk in self._chunks:
            yield chunk


def _encoded(body: Iterable[bytes], encoding: str) -> Callable[[httpx.Request], httpx.Response]:
    return lambda r: httpx.Response(
        200, headers={"content-encoding": encoding}, stream=_Chunks(body)
    )


def _gzip_of_zeros(total: int, chunk: int = 64 * 1024) -> Iterator[bytes]:
    packer = zlib.compressobj(9, zlib.DEFLATED, zlib.MAX_WBITS | 16)
    zeros = bytes(chunk)
    for _ in range(total // chunk):
        if out := packer.compress(zeros):
            yield out
    yield packer.flush()


async def test_size_limit_counts_decompressed_bytes() -> None:
    bomb = gzip.compress(b"\0" * 1_000_000)
    assert len(bomb) < 100_000
    client = http_client(_encoded([bomb], "gzip"), limits=FetchLimits(max_bytes=100_000))
    result = await client.get_page("https://x.io/bomb")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "larger than" in result.error.reason


async def test_gzip_bomb_is_stopped_without_inflating_it_in_memory() -> None:
    limit = 1024 * 1024
    client = http_client(
        _encoded(_gzip_of_zeros(200 * 1024 * 1024), "gzip"), limits=FetchLimits(max_bytes=limit)
    )
    tracemalloc.start()
    try:
        result = await client.get_page("https://x.io/bomb")
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "larger than" in result.error.reason
    assert peak < 8 * limit


@pytest.mark.parametrize("encoding", ["gzip, gzip", "gzip,deflate", "deflate, gzip"])
async def test_stacked_content_encodings_are_refused(encoding: str) -> None:
    layered = gzip.compress(gzip.compress(b"\0" * 10_000_000))
    assert len(layered) < 2_000
    client = http_client(_encoded([layered], encoding))
    result = await client.get_page("https://x.io/layers")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "stacked" in result.error.reason


@pytest.mark.parametrize("encoding", ["br", "zstd", "compress"])
async def test_unknown_content_encoding_is_refused(encoding: str) -> None:
    result = await http_client(_encoded([b"x"], encoding)).get_page("https://x.io/x")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "not accepted" in result.error.reason


@pytest.mark.parametrize(
    ("encoding", "body"),
    [
        ("gzip", gzip.compress(b"hello world")),
        ("x-gzip", gzip.compress(b"hello world")),
        ("deflate", zlib.compress(b"hello world")),
        ("deflate", zlib.compress(b"hello world")[2:-4]),
        ("identity", b"hello world"),
    ],
)
async def test_single_encoding_is_decoded(encoding: str, body: bytes) -> None:
    chunks = [body[i : i + 3] for i in range(0, len(body), 3)]
    result = await http_client(_encoded(chunks, encoding)).get_page("https://x.io/x")
    assert result and result.value.text == "hello world"


async def test_corrupt_gzip_body_is_a_fetch_failure() -> None:
    result = await http_client(_encoded([b"not gzip at all"], "gzip")).get_page("https://x.io/x")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "cannot decode gzip" in result.error.reason


async def test_slow_response_hits_the_deadline() -> None:
    class Slow(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            while True:
                yield b"x"
                await asyncio.sleep(0.01)

    client = http_client(
        lambda r: httpx.Response(200, stream=Slow()), limits=FetchLimits(deadline_s=0.05)
    )
    result = await client.get_page("https://x.io/slow")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "no complete answer" in result.error.reason


async def test_page_text_uses_declared_charset() -> None:
    body = "Praha – Brno".encode("cp1250")
    client = http_client(
        lambda r: httpx.Response(
            200, content=body, headers={"content-type": "text/html; charset=windows-1250"}
        )
    )
    result = await client.get_page("https://x.io/cz")
    assert result and result.value.text == "Praha – Brno"


async def test_transport_error_after_a_redirect_names_the_redirect_target() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "x.io":
            return httpx.Response(302, headers={"location": "https://y.io/job"})
        raise httpx.ConnectError("refused", request=request)

    result = await http_client(handler).get_page("https://x.io/old")
    assert isinstance(result, Err)
    assert result.error == FetchFailed("https://y.io/job", None, "ConnectError: refused")


def test_retry_after_reads_seconds_and_http_dates() -> None:
    now = datetime(2026, 11, 28, 12, 0, tzinfo=UTC)
    date = "Sat, 28 Nov 2026 12:01:30 GMT"
    assert parse_retry_after(httpx.Headers({"retry-after": "12"}), now) == 12.0
    assert parse_retry_after(httpx.Headers({"retry-after": date}), now) == 90.0
    assert (
        parse_retry_after(httpx.Headers({"retry-after": "Sat, 28 Nov 2026 11:00:00 GMT"}), now)
        == 0.0
    )
    assert parse_retry_after(httpx.Headers({"retry-after": "soon"}), now) is None
    assert parse_retry_after(httpx.Headers(), now) is None


async def test_cookies_are_neither_kept_nor_sent() -> None:
    sent: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        sent.append(request.headers.get("cookie"))
        if request.url.path == "/login":
            return httpx.Response(302, headers={"location": "/a", "set-cookie": "s=1; Path=/"})
        return httpx.Response(200, headers={"set-cookie": "t=2; Path=/"}, text="ok")

    client = http_client(handler)
    assert await client.get_page("https://x.io/login")
    assert await client.get_page("https://x.io/b")
    assert sent == [None, None, None]


@pytest.mark.parametrize("encoding", ["gzip", "deflate"])
async def test_truncated_compressed_body_is_a_fetch_failure(encoding: str) -> None:
    whole = (
        gzip.compress(b"<html>" * 1000) if encoding == "gzip" else zlib.compress(b"<html>" * 1000)
    )
    result = await http_client(_encoded([whole[: len(whole) // 2]], encoding)).get_page(
        "https://x.io/x"
    )
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "truncated" in result.error.reason


async def test_empty_body_with_a_content_encoding_is_empty() -> None:
    result = await http_client(_encoded([], "gzip")).get_page("https://x.io/x")
    assert result and result.value.text == ""


async def test_guard_refuses_ports_other_than_80_and_443() -> None:
    guard = UrlGuard(PublicResolver())
    assert await guard.refusal(httpx.URL("https://x.io:443/a")) is None
    assert await guard.refusal(httpx.URL("http://x.io:80/a")) is None
    assert await guard.refusal(httpx.URL("https://x.io:8443/a")) is None
    refusal = await guard.refusal(httpx.URL("http://x.io:6379/"))
    assert refusal is not None and "port 6379" in refusal
    assert (
        await UrlGuard(PublicResolver(), allow_private=True).refusal(httpx.URL("http://x.io:6379/"))
        is None
    )


async def test_the_throttle_remembers_no_more_hosts_than_its_limit() -> None:
    throttle = HostThrottle(0.0, max_hosts=2)

    for host in ("a", "b", "c", "d"):
        await throttle.wait(f"https://{host}.cz/")

    assert throttle.hosts == ("c.cz", "d.cz")


async def test_the_throttle_keeps_a_host_whose_interval_has_not_passed() -> None:
    throttle = HostThrottle(0.0, {"slow.cz": 3600.0}, max_hosts=2)

    for host in ("slow", "a", "b", "c"):
        await throttle.wait(f"https://{host}.cz/")

    assert throttle.hosts == ("slow.cz", "c.cz")


async def test_the_first_request_to_a_host_does_not_wait_right_after_boot(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(http, "time", SimpleNamespace(monotonic=lambda: 5.0))
    throttle = HostThrottle(0.0, {"slow.cz": 3600.0})

    async with asyncio.timeout(1):
        await throttle.wait("https://slow.cz/")


async def test_the_throttle_keeps_a_host_that_a_request_waits_for() -> None:
    throttle = HostThrottle(0.05, max_hosts=1)
    await throttle.wait("https://a.cz/")
    waiting = asyncio.create_task(throttle.wait("https://a.cz/"))
    await asyncio.sleep(0)

    await throttle.wait("https://b.cz/")

    assert "a.cz" in throttle.hosts
    await waiting


_MEMBERS = gzip.compress(b"hello ") + gzip.compress(b"") + gzip.compress(b"world")


@pytest.mark.parametrize("chunk", [1, 7, len(_MEMBERS)])
async def test_every_member_of_a_gzip_body_is_decoded(chunk: int) -> None:
    chunks = [_MEMBERS[i : i + chunk] for i in range(0, len(_MEMBERS), chunk)]
    result = await http_client(_encoded(chunks, "gzip")).get_page("https://x.io/x")
    assert isinstance(result, Ok)
    assert result.value.text == "hello world"


@pytest.mark.parametrize("junk", [b"\0" * 8, b"junk", b"\x1f", b"x" + gzip.compress(b"more")])
async def test_bytes_after_the_last_gzip_member_are_ignored(junk: bytes) -> None:
    body = gzip.compress(b"hello")
    result = await http_client(_encoded([body, junk], "gzip")).get_page("https://x.io/x")
    assert isinstance(result, Ok)
    assert result.value.text == "hello"


@pytest.mark.parametrize("cut", [2, 15])
async def test_a_truncated_later_gzip_member_is_a_fetch_failure(cut: int) -> None:
    body = gzip.compress(b"hello") + gzip.compress(b"world")[:cut]
    result = await http_client(_encoded([body], "gzip")).get_page("https://x.io/x")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "truncated" in result.error.reason


async def test_size_limit_counts_every_gzip_member() -> None:
    body = gzip.compress(b"\0" * 60_000) * 2
    client = http_client(_encoded([body], "gzip"), limits=FetchLimits(max_bytes=100_000))
    result = await client.get_page("https://x.io/x")
    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "larger than" in result.error.reason


@pytest.mark.parametrize(("target", "foreign"), [("x.io", False), ("elsewhere.io", True)])
async def test_a_rate_limit_after_a_redirect_says_whether_the_host_changed(
    target: str, foreign: bool
) -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/a":
            return httpx.Response(302, headers={"location": f"https://{target}/b"})
        return httpx.Response(429, headers={"retry-after": "12"})

    result = await http_client(handler).get_page("https://x.io/a")
    assert result == Err(RateLimited(f"https://{target}/b", 12.0, foreign_host=foreign))


class _Pacer:
    def __init__(self, answer: Result[float, StorageFailed]) -> None:
        self.answer = answer
        self.asked: list[tuple[str, float]] = []

    async def reserve(self, host: str, interval_s: float) -> Result[float, StorageFailed]:
        self.asked.append((host, interval_s))
        return self.answer


async def test_only_hosts_with_an_interval_of_their_own_are_shared() -> None:
    pacer = _Pacer(Ok(0.0))
    throttle = HostThrottle(0.001, {"www.jobs.cz": 0.002, "free.cz": 0.0}, shared=pacer)

    for url in ("https://www.jobs.cz/a", "https://other.cz/a", "https://free.cz/a"):
        await throttle.wait(url)

    assert pacer.asked == [("www.jobs.cz", 0.002)]


async def test_the_throttle_waits_for_its_shared_slot() -> None:
    throttle = HostThrottle(0.0, {"www.jobs.cz": 0.001}, shared=_Pacer(Ok(0.05)))
    started = time.monotonic()

    await throttle.wait("https://www.jobs.cz/a")

    # a little under the slot: the timer of Windows is coarse
    assert time.monotonic() - started >= 0.03


async def test_without_the_shared_state_the_throttle_still_spaces_its_own_requests() -> None:
    pacer = _Pacer(Err(StorageFailed("database is down")))
    throttle = HostThrottle(0.0, {"www.jobs.cz": 0.05}, shared=pacer)
    started = time.monotonic()

    await throttle.wait("https://www.jobs.cz/a")
    await throttle.wait("https://www.jobs.cz/b")

    assert time.monotonic() - started >= 0.03
    assert len(pacer.asked) == 2
