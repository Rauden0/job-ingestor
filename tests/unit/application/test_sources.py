from datetime import timedelta

from job_ingestor.application.sources import (
    DiscoverSources,
    RegisterSource,
    ScheduleCrawlNow,
    SetSourceEnabled,
)
from job_ingestor.domain.errors import (
    CrawlInProgress,
    FetchFailed,
    InvalidSourceConfig,
    SourceAlreadyRegistered,
    SourceNotDetected,
    SourceNotFound,
)
from job_ingestor.domain.result import Err, Ok
from job_ingestor.domain.source import SourceDraft, SourceKind, SourceSettings
from tests.unit.fakes import NOW, FixedClock, InMemorySourceRepository, StubPageFetcher


def register(repository: InMemorySourceRepository) -> RegisterSource:
    return RegisterSource(repository, FixedClock())


async def test_register_source_stores_valid_draft_due_now() -> None:
    repository = InMemorySourceRepository()
    result = await register(repository).execute(SourceDraft(SourceKind.ASHBY, "kiwi"))
    assert result
    assert result.value.schedule.next_crawl_at == NOW
    assert list(repository.sources) == [result.value.id]


async def test_register_source_rejects_invalid_draft_without_storing() -> None:
    repository = InMemorySourceRepository()
    result = await register(repository).execute(SourceDraft(SourceKind.RSS, "feed"))
    assert isinstance(result, Err)
    assert isinstance(result.error, InvalidSourceConfig)
    assert not repository.sources


async def test_register_source_reports_duplicate() -> None:
    repository = InMemorySourceRepository()
    await register(repository).execute(SourceDraft(SourceKind.LEVER, "acme"))
    result = await register(repository).execute(SourceDraft(SourceKind.LEVER, "acme"))
    assert result == Err(SourceAlreadyRegistered(SourceKind.LEVER, "acme"))


async def test_discover_sources_registers_every_detected_board() -> None:
    page = '<a href="https://jobs.lever.co/acme/1"></a><a href="https://jobs.ashbyhq.com/acme"></a>'
    repository = InMemorySourceRepository()
    await register(repository).execute(SourceDraft(SourceKind.LEVER, "acme"))
    fetcher = StubPageFetcher({"https://acme.com/careers": Ok(page)})

    result = await DiscoverSources(fetcher, register(repository)).execute(
        "https://acme.com/careers"
    )

    assert result
    assert [s.kind for s in result.value.registered] == [SourceKind.ASHBY]
    assert result.value.skipped == (SourceAlreadyRegistered(SourceKind.LEVER, "acme"),)


async def test_discover_sources_fails_when_nothing_detected() -> None:
    fetcher = StubPageFetcher({"https://acme.com": Ok("<p>no boards</p>")})
    discover = DiscoverSources(fetcher, register(InMemorySourceRepository()))
    assert await discover.execute("https://acme.com") == Err(SourceNotDetected("https://acme.com"))


async def test_discover_sources_passes_fetch_error_through() -> None:
    error = FetchFailed("https://acme.com", 500, "server error")
    fetcher = StubPageFetcher({"https://acme.com": Err(error)})
    discover = DiscoverSources(fetcher, register(InMemorySourceRepository()))
    assert await discover.execute("https://acme.com") == Err(error)


async def test_discover_sources_keeps_workday_settings() -> None:
    page = "https://nxp.wd3.myworkdayjobs.com/careers"
    fetcher = StubPageFetcher({"https://nxp.com": Ok(page)})
    result = await DiscoverSources(fetcher, register(InMemorySourceRepository())).execute(
        "https://nxp.com"
    )
    assert result
    assert result.value.registered[0].settings == SourceSettings(
        host="nxp.wd3.myworkdayjobs.com", site="careers"
    )


async def test_set_source_enabled_toggles_and_reports_missing() -> None:
    repository = InMemorySourceRepository()
    source = (await register(repository).execute(SourceDraft(SourceKind.LEVER, "a"))).unwrap()
    disabled = await SetSourceEnabled(repository).execute(source.id, False)
    assert disabled and not disabled.value.enabled
    assert await SetSourceEnabled(repository).execute(99, True) == Err(SourceNotFound(99))


async def test_schedule_crawl_now_makes_source_due() -> None:
    repository = InMemorySourceRepository()
    clock = FixedClock()
    source = (
        await RegisterSource(repository, clock).execute(SourceDraft(SourceKind.LEVER, "a"))
    ).unwrap()
    clock.current = NOW + timedelta(hours=1)
    result = await ScheduleCrawlNow(repository, clock).execute(source.id)
    assert result
    assert result.value.schedule.next_crawl_at == clock.current


async def test_schedule_crawl_now_refuses_while_a_crawl_is_leased_out() -> None:
    repository = InMemorySourceRepository()
    clock = FixedClock()
    source = (
        await RegisterSource(repository, clock).execute(SourceDraft(SourceKind.LEVER, "a"))
    ).unwrap()
    (await repository.lease_due(NOW, timedelta(minutes=15), 10)).unwrap()

    result = await ScheduleCrawlNow(repository, clock).execute(source.id)

    assert result == Err(CrawlInProgress(source.id, NOW + timedelta(minutes=15)))
    assert repository.sources[source.id].schedule.next_crawl_at == NOW + timedelta(minutes=15)
    clock.current = NOW + timedelta(minutes=16)
    assert await ScheduleCrawlNow(repository, clock).execute(source.id)
