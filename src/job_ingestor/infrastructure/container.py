import asyncio
import time
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import aio_pika
import httpx
from aio_pika.abc import AbstractChannel, AbstractRobustConnection
from dishka import AsyncContainer, Provider, Scope, from_context, make_async_container, provide
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from job_ingestor.application import ports
from job_ingestor.application.adapter_settings import (
    AdapterCatalog,
    AdapterResolver,
    GetAdapterSettings,
    ListAdapterSettings,
    UpdateAdapterSettings,
)
from job_ingestor.application.crawling import CrawlSource, PlanCrawls
from job_ingestor.application.forwarding import CircuitBreaker, ForwardToMatcher, RateLimiter
from job_ingestor.application.ports import (
    AdapterFactory,
    Adapters,
    Clock,
    EventPublisher,
    JobMatcher,
    PageFetcher,
    Timer,
)
from job_ingestor.application.sources import (
    DiscoverSources,
    GetSource,
    ListSources,
    RegisterSource,
    ScheduleCrawlNow,
    SetSourceEnabled,
    SummarizeHealth,
)
from job_ingestor.application.undelivered import ForgetUndeliveredPosting
from job_ingestor.infrastructure.adapters.registry import RegistryAdapterFactory, adapter_catalog
from job_ingestor.infrastructure.db.adapter_settings_repository import AdapterSettingsRepository
from job_ingestor.infrastructure.db.fingerprint_store import FingerprintStore
from job_ingestor.infrastructure.db.host_pacer import DatabaseHostPacer
from job_ingestor.infrastructure.db.readiness import DatabaseReadiness
from job_ingestor.infrastructure.db.source_repository import SourceRepository
from job_ingestor.infrastructure.http import (
    FetchLimits,
    HostThrottle,
    HttpClient,
    SystemResolver,
    UrlGuard,
    build_client,
)
from job_ingestor.infrastructure.jobmatcher import JobMatcherClient, build_jobmatcher_http
from job_ingestor.infrastructure.rabbitmq.messages import (
    CRAWL_REQUESTED_QUEUE,
    INGESTOR_RETRY_EXCHANGE,
    REPEATER_LISTINGS_QUEUE,
    REPEATER_POSTINGS_QUEUE,
    REPEATER_RETRY_EXCHANGE,
)
from job_ingestor.infrastructure.rabbitmq.publisher import AmqpEventPublisher
from job_ingestor.infrastructure.rabbitmq.redelivery import Redeliverer, Redeliverers
from job_ingestor.infrastructure.rabbitmq.topology import (
    Exchanges,
    declare_topology,
    queues_without_delivery_limit,
)
from job_ingestor.infrastructure.settings import Settings


class SystemClock:
    def now(self) -> datetime:
        return datetime.now(UTC)


class SystemTimer:
    def monotonic(self) -> float:
        return time.monotonic()

    async def sleep(self, seconds: float) -> None:
        await asyncio.sleep(seconds)


class InfrastructureProvider(Provider):
    scope = Scope.APP

    settings = from_context(provides=Settings)
    clock = provide(SystemClock, provides=Clock)

    # Typed factories rather than provide(Class, provides=Port): mypy then checks that each
    # implementation really satisfies its port.
    @provide
    def sources(self, engine: AsyncEngine) -> ports.SourceRepository:
        return SourceRepository(engine)

    @provide
    def fingerprints(self, engine: AsyncEngine) -> ports.FingerprintStore:
        return FingerprintStore(engine)

    @provide
    def adapter_settings(self, engine: AsyncEngine) -> ports.AdapterSettingsRepository:
        return AdapterSettingsRepository(engine)

    @provide
    def readiness(self, engine: AsyncEngine) -> ports.Readiness:
        return DatabaseReadiness(engine)

    @provide
    async def engine(self, settings: Settings) -> AsyncIterator[AsyncEngine]:
        engine = create_async_engine(settings.database_url, pool_pre_ping=True)
        yield engine
        await engine.dispose()

    @provide
    async def http_client(self, settings: Settings) -> AsyncIterator[httpx.AsyncClient]:
        client = build_client(
            settings.http_timeout_s,
            settings.http_max_connections,
            allow_private=settings.http_allow_private_networks,
        )
        yield client
        await client.aclose()

    @provide
    def throttle(self, settings: Settings, engine: AsyncEngine) -> HostThrottle:
        return HostThrottle(
            settings.host_min_interval_s,
            settings.host_intervals_s,
            shared=DatabaseHostPacer(engine),
        )

    @provide
    def url_guard(self, settings: Settings) -> UrlGuard:
        return UrlGuard(SystemResolver(), allow_private=settings.http_allow_private_networks)

    @provide
    def http(
        self,
        client: httpx.AsyncClient,
        throttle: HostThrottle,
        guard: UrlGuard,
        settings: Settings,
    ) -> HttpClient:
        limits = FetchLimits(
            max_bytes=settings.http_max_response_bytes,
            deadline_s=settings.http_deadline_s,
            max_sitemap_bytes=settings.http_max_sitemap_bytes,
            default_retry_after_s=settings.http_default_retry_after_s,
        )
        return HttpClient(client, throttle, guard, limits)

    @provide
    def page_fetcher(self, http: HttpClient) -> PageFetcher:
        return http

    @provide
    def adapter_factory(self, http: HttpClient) -> AdapterFactory:
        return RegistryAdapterFactory(http)

    adapters = provide(AdapterResolver, provides=Adapters)


class MessagingProvider(Provider):
    scope = Scope.APP

    @provide
    async def connection(self, settings: Settings) -> AsyncIterator[AbstractRobustConnection]:
        connection = await aio_pika.connect_robust(settings.amqp_url)
        yield connection
        await connection.close()

    @provide
    async def channel(self, connection: AbstractRobustConnection) -> AbstractChannel:
        return await connection.channel(publisher_confirms=True)

    @provide
    async def exchanges(self, channel: AbstractChannel, settings: Settings) -> Exchanges:
        async with await aio_pika.connect(settings.amqp_url) as probe:
            without_limit = await queues_without_delivery_limit(probe, settings.delivery_limit)
        return await declare_topology(
            channel, settings.delivery_limit, settings.retry_delays_s, without_limit
        )

    @provide
    async def redeliverers(
        self, channel: AbstractChannel, exchanges: Exchanges, settings: Settings
    ) -> Redeliverers:
        # Exchanges is requested so the topology, retry exchanges included, is declared first.
        ingestor_retry = await channel.get_exchange(INGESTOR_RETRY_EXCHANGE)
        repeater_retry = await channel.get_exchange(REPEATER_RETRY_EXCHANGE)
        dead_letter = channel.default_exchange
        delays_s = settings.retry_delays_s
        return Redeliverers(
            crawl=Redeliverer(ingestor_retry, dead_letter, CRAWL_REQUESTED_QUEUE, delays_s),
            postings=Redeliverer(repeater_retry, dead_letter, REPEATER_POSTINGS_QUEUE, delays_s),
            listings=Redeliverer(repeater_retry, dead_letter, REPEATER_LISTINGS_QUEUE, delays_s),
        )

    publisher = provide(AmqpEventPublisher, provides=EventPublisher)


class ForwardingProvider(Provider):
    scope = Scope.APP

    timer = provide(SystemTimer, provides=Timer)

    @provide
    async def jobmatcher_client(self, settings: Settings) -> AsyncIterator[JobMatcherClient]:
        client = build_jobmatcher_http(
            settings.jobmatcher_url, settings.repeater_timeout_s, settings.ingest_token()
        )
        yield JobMatcherClient(client, settings.jobmatcher_probe_timeout_s)
        await client.aclose()

    @provide
    def jobmatcher(self, client: JobMatcherClient) -> JobMatcher:
        return client

    @provide
    def breaker(self, matcher: JobMatcher, timer: Timer, settings: Settings) -> CircuitBreaker:
        return CircuitBreaker(
            matcher, timer, settings.breaker_first_pause_s, settings.breaker_max_pause_s
        )

    @provide
    def limiter(self, settings: Settings, timer: Timer) -> RateLimiter:
        return RateLimiter(settings.repeater_rate_per_s, timer)

    @provide
    def forward(
        self,
        matcher: JobMatcher,
        breaker: CircuitBreaker,
        limiter: RateLimiter,
        timer: Timer,
        settings: Settings,
    ) -> ForwardToMatcher:
        return ForwardToMatcher(
            matcher,
            breaker,
            limiter,
            timer,
            settings.repeater_concurrency,
            settings.repeater_max_hold_s,
        )


class UseCaseProvider(Provider):
    scope = Scope.APP

    register_source = provide(RegisterSource)
    discover_sources = provide(DiscoverSources)
    set_source_enabled = provide(SetSourceEnabled)
    schedule_crawl_now = provide(ScheduleCrawlNow)
    list_sources = provide(ListSources)
    summarize_health = provide(SummarizeHealth)
    get_source = provide(GetSource)
    list_adapter_settings = provide(ListAdapterSettings)
    get_adapter_settings = provide(GetAdapterSettings)
    update_adapter_settings = provide(UpdateAdapterSettings)
    forget_undelivered_posting = provide(ForgetUndeliveredPosting)

    @provide
    def adapter_catalog(self) -> AdapterCatalog:
        return adapter_catalog()

    @provide
    def plan_crawls(
        self,
        repository: ports.SourceRepository,
        publisher: EventPublisher,
        clock: Clock,
        settings: Settings,
    ) -> PlanCrawls:
        return PlanCrawls(repository, publisher, clock, timedelta(seconds=settings.crawl_lease_s))

    @provide
    def crawl_source(
        self,
        repository: ports.SourceRepository,
        fingerprints: ports.FingerprintStore,
        adapters: ports.Adapters,
        publisher: EventPublisher,
        clock: Clock,
        settings: Settings,
    ) -> CrawlSource:
        lease = timedelta(seconds=settings.crawl_lease_s)
        return CrawlSource(repository, fingerprints, adapters, publisher, clock, lease)


def build_container(settings: Settings, *extra: Provider) -> AsyncContainer:
    return make_async_container(
        InfrastructureProvider(),
        MessagingProvider(),
        ForwardingProvider(),
        UseCaseProvider(),
        *extra,
        context={Settings: settings},
    )
