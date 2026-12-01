import asyncio
import codecs
import ipaddress
import json
import math
import re
import socket
import time
from collections import OrderedDict
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from http.cookiejar import CookieJar, DefaultCookiePolicy
from itertools import islice
from typing import Protocol
from urllib.parse import urlsplit

import httpcore
import httpx

from job_ingestor.domain.errors import FetchError, FetchFailed, RateLimited, StorageFailed
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.infrastructure.inflate import BoundedInflater, InflateError, TooLarge
from job_ingestor.log import get_logger

USER_AGENT = "job-ingestor/0.1 (job search aggregator)"
# Sources name the hosts, and sitemaps add more: far more than a crawler talks to at a time.
MAX_THROTTLED_HOSTS = 1024
HTTP_ERRORS = (httpx.HTTPError, httpx.InvalidURL)
WEB_SCHEMES = frozenset({"http", "https"})
DEFAULT_PORTS = {"http": 80, "https": 443}
# Anything else would let a source or a redirect use the crawler to probe other services
# (SSH, SMTP, Redis) on public hosts.
WEB_PORTS = frozenset({80, 443, 8080, 8443})
# The body is read raw and inflated by BoundedInflater, which knows only these two.
ACCEPT_ENCODING = "gzip, deflate"
GZIP_MAGIC = b"\x1f\x8b"

log = get_logger(__name__)

type Params = Mapping[str, str | int]
type Follow = Callable[[str], bool]
type SocketOption = (
    tuple[int, int, int] | tuple[int, int, bytes | bytearray] | tuple[int, int, None, int]
)
type IpAddress = ipaddress.IPv4Address | ipaddress.IPv6Address


@dataclass(frozen=True, slots=True)
class Page:
    url: str
    text: str


@dataclass(frozen=True, slots=True)
class FetchLimits:
    max_bytes: int = 10 * 1024 * 1024
    deadline_s: float = 120.0
    max_redirects: int = 5
    default_retry_after_s: float = 60.0
    # the sitemap protocol allows 50 MB in one file
    max_sitemap_bytes: int = 50 * 1024 * 1024


@dataclass(frozen=True, slots=True)
class Fetched:
    url: str
    status: int
    headers: httpx.Headers
    content: bytes
    # the charset of the Content-Type header
    encoding: str | None

    @property
    def text(self) -> str:
        """Decoded as a browser decodes HTML: a byte order mark, else the header's charset,
        else the page's own `<meta charset>` (or XML declaration), else UTF-8."""
        declared = self.encoding or meta_charset(self.content) or xml_encoding(self.content)
        return decode(self.content, bom_encoding(self.content) or declared)

    @property
    def xml_text(self) -> str:
        """Decoded as an XML document: a byte order mark, else the encoding its XML
        declaration names, else the header's charset, else UTF-8. Feeds and sitemaps are
        written by the software that names their encoding; the header is often a server
        default."""
        declared = xml_encoding(self.content) or self.encoding
        return decode(self.content, bom_encoding(self.content) or declared)


# Where the HTML standard's prescan looks for <meta charset>; also enough for an XML declaration.
SNIFF_BYTES = 1024
_BOMS = (
    (codecs.BOM_UTF8, "utf-8-sig"),
    (codecs.BOM_UTF16_LE, "utf-16"),
    (codecs.BOM_UTF16_BE, "utf-16"),
)
_XML_DECLARATION_RE = re.compile(rb"""<\?xml\s[^>]*?\bencoding\s*=\s*["']([A-Za-z0-9._:-]+)["']""")
_META_CHARSET_RE = re.compile(
    rb"""<meta\b[^>]*?\bcharset\s*=\s*["']?\s*([A-Za-z0-9._:-]+)""", re.IGNORECASE
)


def bom_encoding(content: bytes) -> str | None:
    return next((name for bom, name in _BOMS if content.startswith(bom)), None)


def xml_encoding(content: bytes) -> str | None:
    found = _XML_DECLARATION_RE.match(content[:SNIFF_BYTES].lstrip())
    return found.group(1).decode("ascii") if found else None


def meta_charset(content: bytes) -> str | None:
    found = _META_CHARSET_RE.search(content[:SNIFF_BYTES])
    return found.group(1).decode("ascii") if found else None


def decode(content: bytes, encoding: str | None) -> str:
    """An unknown encoding name falls back to UTF-8; bytes the encoding cannot read become
    U+FFFD rather than failing the page."""
    try:
        return content.decode(encoding or "utf-8", errors="replace")
    except LookupError:
        return content.decode("utf-8", errors="replace")


class Resolver(Protocol):
    async def addresses(self, host: str, port: int) -> tuple[str, ...]: ...


class SystemResolver:
    async def addresses(self, host: str, port: int) -> tuple[str, ...]:
        infos = await asyncio.get_running_loop().getaddrinfo(host, port, type=socket.SOCK_STREAM)
        return tuple(str(info[4][0]) for info in infos)


class UrlGuard:
    """Refuses URLs that are not http(s) or whose host resolves to a non-public address, before
    anything is sent, so neither a registered source nor a redirect can reach the internal
    network. A DNS answer that changes after this check is caught by PinnedBackend, which
    checks again at connect time and connects only to the address it checked."""

    def __init__(self, resolver: Resolver, allow_private: bool = False) -> None:
        self._resolver = resolver
        self._allow_private = allow_private

    async def refusal(self, url: httpx.URL) -> str | None:
        if url.scheme not in WEB_SCHEMES:
            return f"scheme {url.scheme or '<none>'} is not allowed"
        if not url.host:
            return "URL has no host"
        if self._allow_private:
            return None
        port = url.port or DEFAULT_PORTS[url.scheme]
        if port not in WEB_PORTS:
            return f"port {port} is not a web port"
        addresses = await public_addresses(self._resolver, url.host, port)
        return None if addresses else addresses.error


async def public_addresses(
    resolver: Resolver, host: str, port: int
) -> Result[tuple[str, ...], str]:
    try:
        found = await resolver.addresses(host, port)
    except (OSError, UnicodeError) as exc:
        return Err(f"cannot resolve {host}: {exc}")
    blocked = [a for a in found if not is_public_address(a)]
    if blocked or not found:
        return Err(f"{host} resolves to a non-public address {blocked[:1]}")
    return Ok(tuple(dict.fromkeys(found)))


class PinnedBackend(httpcore.AsyncNetworkBackend):
    """Network backend that resolves the host itself, refuses the connection unless every
    address is public, and then connects to one of those checked addresses. httpx never
    resolves the name again, so a short-TTL record cannot pass the check and then point the
    connection at an internal service (DNS rebinding). TLS is unaffected: httpcore still sends
    the URL's hostname as SNI and verifies the certificate against it, and httpx sets the Host
    header from the URL."""

    def __init__(
        self,
        resolver: Resolver,
        allow_private: bool = False,
        inner: httpcore.AsyncNetworkBackend | None = None,
    ) -> None:
        self._resolver = resolver
        self._allow_private = allow_private
        self._inner = inner or httpcore.AnyIOBackend()

    async def connect_tcp(
        self,
        host: str,
        port: int,
        timeout: float | None = None,  # noqa: ASYNC109 - httpcore's interface
        local_address: str | None = None,
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        if self._allow_private:
            return await self._inner.connect_tcp(host, port, timeout, local_address, socket_options)
        addresses = await public_addresses(self._resolver, host, port)
        if not addresses:
            raise httpcore.ConnectError(f"refused: {addresses.error}")
        failure: Exception = httpcore.ConnectError(f"no address of {host} accepted a connection")
        for address in addresses.value:
            try:
                return await self._inner.connect_tcp(
                    address, port, timeout, local_address, socket_options
                )
            except (httpcore.ConnectError, httpcore.ConnectTimeout) as exc:
                failure = exc
        raise failure

    async def connect_unix_socket(
        self,
        path: str,
        timeout: float | None = None,  # noqa: ASYNC109 - httpcore's interface
        socket_options: Iterable[SocketOption] | None = None,
    ) -> httpcore.AsyncNetworkStream:
        raise httpcore.ConnectError("unix sockets are not allowed")

    async def sleep(self, seconds: float) -> None:
        await self._inner.sleep(seconds)


class PinnedTransport(httpx.AsyncHTTPTransport):
    """httpx's transport with its connection pool rebuilt on PinnedBackend. httpx has no
    public way to pass a network backend, so the pool it built is replaced; `_pool` is the
    attribute every request goes through (checked against httpx 0.28/0.29)."""

    def __init__(self, backend: httpcore.AsyncNetworkBackend, limits: httpx.Limits) -> None:
        super().__init__(limits=limits, trust_env=False)
        self._pool = httpcore.AsyncConnectionPool(
            ssl_context=httpx.create_ssl_context(trust_env=False),
            max_connections=limits.max_connections,
            max_keepalive_connections=limits.max_keepalive_connections,
            keepalive_expiry=limits.keepalive_expiry,
            network_backend=backend,
        )


_NAT64_WELL_KNOWN = ipaddress.IPv6Network("64:ff9b::/96")
_NAT64_LOCAL_USE = ipaddress.IPv6Network("64:ff9b:1::/48")
_IPV4_COMPATIBLE = ipaddress.IPv6Network("::/96")


def is_public_address(address: str) -> bool:
    try:
        ip: IpAddress = ipaddress.ip_address(address.split("%", 1)[0])
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address):
        if ip in _NAT64_LOCAL_USE:
            return False
        embedded = _embedded_ipv4(ip)
        if embedded is not None:
            return is_public_address(str(embedded))
    return ip.is_global and not ip.is_multicast


def _embedded_ipv4(ip: ipaddress.IPv6Address) -> ipaddress.IPv4Address | None:
    """IPv6 forms that reach an IPv4 host: mapped (::ffff:a.b.c.d), NAT64 (64:ff9b::a.b.c.d,
    translated by a NAT64 gateway), the deprecated IPv4-compatible ::a.b.c.d and 6to4."""
    if ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    if ip in _NAT64_WELL_KNOWN or ip in _IPV4_COMPATIBLE:
        return ipaddress.IPv4Address(int(ip) & 0xFFFFFFFF)
    return ip.sixtofour


@dataclass(slots=True)
class _HostSlot:
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)
    last_request: float = -math.inf
    # requests holding or waiting for the lock
    users: int = 0


class SharedPacer(Protocol):
    async def reserve(self, host: str, interval_s: float) -> Result[float, StorageFailed]:
        """Reserves the next request slot of `host` among all processes and returns the
        seconds until it starts."""
        ...


class HostThrottle:
    """Spaces the requests to one host. Those to a host with an interval of its own in
    `per_host` are also spaced across processes, through `shared`."""

    def __init__(
        self,
        min_interval_s: float,
        per_host: Mapping[str, float] | None = None,
        max_hosts: int = MAX_THROTTLED_HOSTS,
        shared: SharedPacer | None = None,
    ) -> None:
        self._shared = shared
        self._default = min_interval_s
        self._per_host = dict(per_host or {})
        self._max_hosts = max_hosts
        # least recently asked for first
        self._slots: OrderedDict[str, _HostSlot] = OrderedDict()

    @property
    def hosts(self) -> tuple[str, ...]:
        """The hosts it remembers."""
        return tuple(self._slots)

    async def wait(self, url: str) -> None:
        host = _host(url)
        slot = self._slot(host)
        slot.users += 1
        try:
            async with slot.lock:
                interval = self._interval(host)
                elapsed = time.monotonic() - slot.last_request
                if elapsed < interval:
                    log.debug("throttling %s for %.2fs", host, interval - elapsed)
                    await asyncio.sleep(interval - elapsed)
                await self._wait_shared(host, interval)
                slot.last_request = time.monotonic()
        finally:
            slot.users -= 1

    async def _wait_shared(self, host: str, interval: float) -> None:
        """Only configured hosts, so the shared state stays as small as the configuration.
        Called under the host's lock: each process holds at most one slot ahead."""
        if self._shared is None or host not in self._per_host or interval <= 0:
            return
        reserved = await self._shared.reserve(host, interval)
        if not reserved:
            log.warning(
                "cannot share the throttle of %s, spacing this process's requests only: %s",
                host,
                reserved.error.reason,
            )
        elif reserved.value > 0:
            log.debug("another process uses %s, waiting %.2fs", host, reserved.value)
            await asyncio.sleep(reserved.value)

    def _interval(self, host: str) -> float:
        return self._per_host.get(host, self._default)

    def _slot(self, host: str) -> _HostSlot:
        slot = self._slots.get(host)
        if slot is None:
            self._make_room()
            slot = self._slots[host] = _HostSlot()
        self._slots.move_to_end(host)
        return slot

    def _make_room(self) -> None:
        """Forgets, oldest first, hosts that no request waits for and whose interval has passed:
        a new slot treats them the same. Hosts still being throttled stay, above the limit if
        there are that many."""
        excess = len(self._slots) - self._max_hosts + 1
        if excess <= 0:
            return
        now = time.monotonic()
        idle = (
            host
            for host, slot in self._slots.items()
            if not slot.users and now - slot.last_request >= self._interval(host)
        )
        for host in tuple(islice(idle, excess)):
            del self._slots[host]


class HttpClient:
    def __init__(
        self,
        client: httpx.AsyncClient,
        throttle: HostThrottle,
        guard: UrlGuard,
        limits: FetchLimits | None = None,
    ) -> None:
        self._client = client
        # One jar for every source would hand one source's session cookies to any other on
        # the same domain and grow without bound; no adapter needs cookies.
        self._client.cookies = CookieJar(DefaultCookiePolicy(allowed_domains=[]))
        self._throttle = throttle
        self._guard = guard
        self._limits = limits or FetchLimits()

    async def get_json(self, url: str, params: Params | None = None) -> Result[object, FetchError]:
        response = await self._send("GET", url, params=params)
        return response.and_then(_json)

    async def post_json(self, url: str, body: object) -> Result[object, FetchError]:
        response = await self._send("POST", url, body=body)
        return response.and_then(_json)

    async def get_page(
        self, url: str, params: Params | None = None, follow: Follow | None = None
    ) -> Result[Page, FetchError]:
        """A redirect to a URL that `follow` refuses is not requested: the page then has that
        URL and no text."""
        response = await self._send("GET", url, params=params, follow=follow)
        return response.map(lambda r: Page(r.url, r.text))

    async def fetch_text(self, url: str) -> Result[str, FetchError]:
        page = await self.get_page(url)
        return page.map(lambda p: p.text)

    async def fetch_xml(self, url: str) -> Result[str, FetchError]:
        """An XML document, decoded by its own encoding declaration (see `Fetched.xml_text`)."""
        response = await self._send("GET", url)
        return response.map(lambda r: r.xml_text)

    async def fetch_sitemap(self, url: str) -> Result[str, FetchError]:
        """`fetch_xml` with the sitemap size limit, which also inflates a gzip file
        (`.xml.gz`) sent without a Content-Encoding."""
        limit = self._limits.max_sitemap_bytes
        response = await self._send("GET", url, max_bytes=limit)
        unpacked = response.and_then(lambda r: _gunzip_file(r, limit))
        return unpacked.map(lambda r: r.xml_text)

    async def _send(
        self,
        method: str,
        url: str,
        params: Params | None = None,
        body: object = None,
        follow: Follow | None = None,
        max_bytes: int | None = None,
    ) -> Result[Fetched, FetchError]:
        started = time.monotonic()
        visited = [url]
        try:
            async with asyncio.timeout(self._limits.deadline_s):
                request = self._client.build_request(method, url, params=params, json=body)
                limit = max_bytes or self._limits.max_bytes
                fetched = await self._follow(request, visited, follow, limit)
        except HTTP_ERRORS as exc:
            log.debug("%s %s failed: %s", method, visited[-1], type(exc).__name__)
            return Err(FetchFailed(visited[-1], None, f"{type(exc).__name__}: {exc}"))
        except TimeoutError:
            reason = f"no complete answer in {self._limits.deadline_s}s"
            return Err(FetchFailed(visited[-1], None, reason))
        if fetched:
            elapsed_ms = (time.monotonic() - started) * 1000
            log.debug("%s %s -> %d in %.0f ms", method, url, fetched.value.status, elapsed_ms)
        asked = request.url.host
        return fetched.and_then(
            lambda answer: _check_status(answer, asked, self._limits.default_retry_after_s)
        )

    async def _follow(
        self, request: httpx.Request, visited: list[str], follow: Follow | None, max_bytes: int
    ) -> Result[Fetched, FetchError]:
        """`visited` ends with the URL being fetched, so an exception names the host that
        failed, not the first one of the redirect chain."""
        for _ in range(self._limits.max_redirects + 1):
            visited.append(str(request.url))
            refusal = await self._guard.refusal(request.url)
            if refusal is not None:
                log.warning("refused to fetch %s: %s", request.url, refusal)
                return Err(FetchFailed(str(request.url), None, f"refused: {refusal}"))
            await self._throttle.wait(str(request.url))
            response = await self._client.send(request, stream=True, follow_redirects=False)
            try:
                if response.next_request is None:
                    return await self._read(response, max_bytes)
                request = response.next_request
                target = str(request.url)
                if follow is not None and not follow(target):
                    status, headers = response.status_code, response.headers
                    return Ok(Fetched(target, status, headers, b"", None))
            finally:
                await response.aclose()
        return Err(FetchFailed(str(request.url), None, "too many redirects"))

    async def _read(self, response: httpx.Response, max_bytes: int) -> Result[Fetched, FetchError]:
        url, status = str(response.url), response.status_code
        inflater = BoundedInflater.for_header(
            response.headers.get("content-encoding", ""), max_bytes
        )
        if not inflater:
            return Err(FetchFailed(url, status, inflater.error.reason))
        body = await self._inflate(response, inflater.value, max_bytes)
        if not body:
            return Err(FetchFailed(url, status, _inflate_reason(body.error)))
        return Ok(Fetched(url, status, response.headers, body.value, response.charset_encoding))

    async def _inflate(
        self, response: httpx.Response, inflater: BoundedInflater, max_bytes: int
    ) -> Result[bytes, InflateError]:
        chunks: list[bytes] = []
        received = 0
        async for raw in response.aiter_raw():
            received += len(raw)
            if received > max_bytes:
                return Err(TooLarge(max_bytes))
            chunk = inflater.feed(raw)
            if not chunk:
                return chunk
            chunks.append(chunk.value)
        tail = inflater.finish()
        return tail.map(lambda last: b"".join([*chunks, last]))


def _gunzip_file(response: Fetched, limit: int) -> Result[Fetched, FetchError]:
    if not response.content.startswith(GZIP_MAGIC):
        return Ok(response)
    inflater = BoundedInflater("gzip", limit)
    head = inflater.feed(response.content)
    body = head.and_then(lambda start: inflater.finish().map(lambda tail: start + tail))
    if not body:
        reason = _inflate_reason(body.error)
        return Err(FetchFailed(response.url, response.status, reason))
    return Ok(replace(response, content=body.value))


def _inflate_reason(error: InflateError) -> str:
    if isinstance(error, TooLarge):
        return f"response larger than {error.limit} bytes"
    return error.reason


def _host(url: str) -> str:
    try:
        return urlsplit(url).hostname or ""
    except ValueError:
        return ""


def mark_foreign_host[E](error: E, own_url: str) -> E:
    """Marks a rate limit that came from another host than `own_url`'s."""
    if isinstance(error, RateLimited) and httpx.URL(error.url).host != httpx.URL(own_url).host:
        return replace(error, foreign_host=True)
    return error


def _check_status(
    response: Fetched, asked_host: str, default_retry_after_s: float
) -> Result[Fetched, FetchError]:
    """`asked_host` is the host of the request before any redirect."""
    if response.status == 429:
        retry_after = parse_retry_after(response.headers)
        wait = default_retry_after_s if retry_after is None else retry_after
        redirected_away = httpx.URL(response.url).host != asked_host
        return Err(RateLimited(response.url, wait, foreign_host=redirected_away))
    if response.status >= 400:
        return Err(FetchFailed(response.url, response.status, response.text[:200]))
    return Ok(response)


def parse_retry_after(headers: httpx.Headers, now: datetime | None = None) -> float | None:
    """Seconds to wait from a Retry-After of delay-seconds or an HTTP-date (RFC 9110 10.2.3)."""
    header = headers.get("retry-after", "").strip()
    if header.replace(".", "", 1).isdigit():
        return float(header)
    try:
        when = parsedate_to_datetime(header)
    except (TypeError, ValueError, IndexError):
        return None
    if when.tzinfo is None:
        when = when.replace(tzinfo=UTC)
    return max(0.0, (when - (now or datetime.now(UTC))).total_seconds())


def _json(response: Fetched) -> Result[object, FetchError]:
    try:
        return Ok(json.loads(response.content))
    except (ValueError, RecursionError) as exc:
        return Err(FetchFailed(response.url, response.status, f"invalid json: {exc}"))


def build_client(
    timeout_s: float,
    max_connections: int,
    resolver: Resolver | None = None,
    allow_private: bool = False,
) -> httpx.AsyncClient:
    """trust_env is off: an HTTP(S)_PROXY from the environment would get its own transport,
    and the proxy, not PinnedBackend, would then pick the address to connect to."""
    backend = PinnedBackend(resolver or SystemResolver(), allow_private)
    return httpx.AsyncClient(
        timeout=timeout_s,
        transport=PinnedTransport(backend, httpx.Limits(max_connections=max_connections)),
        trust_env=False,
        headers={"User-Agent": USER_AGENT, "Accept-Encoding": ACCEPT_ENCODING},
    )
