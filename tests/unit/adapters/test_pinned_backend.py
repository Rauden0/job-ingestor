import asyncio
import ssl
from collections.abc import AsyncIterator, Iterable
from dataclasses import dataclass, field
from typing import Any

import httpcore
import httpx
import pytest

from job_ingestor.domain.errors import FetchFailed
from job_ingestor.domain.result import Err
from job_ingestor.infrastructure.http import (
    HostThrottle,
    HttpClient,
    PinnedBackend,
    PinnedTransport,
    UrlGuard,
    build_client,
)

OK = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\nok"


class RecordingStream(httpcore.AsyncMockStream):
    def __init__(self, calls: "Recorded") -> None:
        super().__init__([OK])
        self._calls = calls

    async def write(self, buffer: bytes, timeout: float | None = None) -> None:  # noqa: ASYNC109
        self._calls.written.append(buffer)

    async def start_tls(
        self,
        ssl_context: ssl.SSLContext,
        server_hostname: str | None = None,
        timeout: float | None = None,  # noqa: ASYNC109
    ) -> httpcore.AsyncNetworkStream:
        self._calls.server_hostnames.append(server_hostname)
        return self


@dataclass
class Recorded(httpcore.AsyncNetworkBackend):
    refuse: frozenset[str] = frozenset()
    connected: list[tuple[str, int]] = field(default_factory=list)
    server_hostnames: list[str | None] = field(default_factory=list)
    written: list[bytes] = field(default_factory=list)

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109
        local_address: str | None = None,
        socket_options: Iterable[Any] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        self.connected.append((host, port))
        if host in self.refuse:
            raise httpcore.ConnectError("connection refused")
        return RecordingStream(self)

    async def sleep(self, seconds: float) -> None:
        return None


@dataclass
class ScriptedResolver:
    """Answers each lookup of a host with the next of its answers, like a TTL-0 record."""

    answers: dict[str, list[tuple[str, ...]]]

    async def addresses(self, host: str, port: int) -> tuple[str, ...]:
        answers = self.answers[host]
        return answers.pop(0) if len(answers) > 1 else answers[0]


def pinned_client(resolver: ScriptedResolver, inner: Recorded) -> HttpClient:
    transport = PinnedTransport(PinnedBackend(resolver, inner=inner), httpx.Limits())
    client = httpx.AsyncClient(transport=transport)
    return HttpClient(client, HostThrottle(0.0), UrlGuard(resolver))


async def test_rebinding_after_the_guard_check_is_refused_at_connect() -> None:
    resolver = ScriptedResolver({"rebind.example": [("93.184.216.34",), ("169.254.169.254",)]})
    inner = Recorded()

    result = await pinned_client(resolver, inner).get_page("http://rebind.example/latest")

    assert isinstance(result, Err)
    assert isinstance(result.error, FetchFailed)
    assert "refused" in result.error.reason
    assert "non-public" in result.error.reason
    assert inner.connected == []


async def test_connects_to_the_checked_address_with_hostname_for_sni_and_host() -> None:
    resolver = ScriptedResolver({"jobs.example.com": [("93.184.216.34",), ("93.184.216.35",)]})
    inner = Recorded()

    result = await pinned_client(resolver, inner).get_page("https://jobs.example.com/careers")

    assert result and result.value.text == "ok"
    assert inner.connected == [("93.184.216.35", 443)]
    assert inner.server_hostnames == ["jobs.example.com"]
    assert b"Host: jobs.example.com\r\n" in b"".join(inner.written)


async def test_falls_back_to_the_next_checked_address() -> None:
    addresses = ("93.184.216.34", "2606:2800:220:1:248:1893:25c8:1946")
    inner = Recorded(refuse=frozenset({addresses[0]}))
    backend = PinnedBackend(ScriptedResolver({"x.io": [addresses]}), inner=inner)

    stream = await backend.connect_tcp("x.io", 443)

    assert isinstance(stream, RecordingStream)
    assert [host for host, _ in inner.connected] == list(addresses)


async def test_any_private_address_in_the_answer_refuses_the_connection() -> None:
    inner = Recorded()
    backend = PinnedBackend(
        ScriptedResolver({"x.io": [("93.184.216.34", "10.0.0.1")]}), inner=inner
    )

    with pytest.raises(httpcore.ConnectError, match="non-public"):
        await backend.connect_tcp("x.io", 80)
    assert inner.connected == []


async def test_unix_sockets_are_refused() -> None:
    with pytest.raises(httpcore.ConnectError):
        await PinnedBackend(ScriptedResolver({})).connect_unix_socket("/var/run/docker.sock")


@pytest.fixture
async def local_server() -> AsyncIterator[int]:
    async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await reader.readuntil(b"\r\n\r\n")
        writer.write(OK)
        await writer.drain()
        writer.close()

    server = await asyncio.start_server(answer, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    yield port
    server.close()
    await server.wait_closed()


async def test_real_client_refuses_a_name_that_resolves_to_loopback(local_server: int) -> None:
    resolver = ScriptedResolver({"rebind.example": [("127.0.0.1",)]})
    client = build_client(5.0, 2, resolver=resolver)
    try:
        with pytest.raises(httpx.ConnectError, match="non-public"):
            await client.get(f"http://rebind.example:{local_server}/")
    finally:
        await client.aclose()


async def test_real_client_connects_by_address_when_private_networks_are_allowed(
    local_server: int,
) -> None:
    resolver = ScriptedResolver({"local.example": [("127.0.0.1",)]})
    client = build_client(5.0, 2, resolver=resolver, allow_private=True)
    try:
        response = await client.get(f"http://127.0.0.1:{local_server}/")
    finally:
        await client.aclose()
    assert response.text == "ok"
