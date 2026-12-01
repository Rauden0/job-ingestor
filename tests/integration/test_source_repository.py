import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta

from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from job_ingestor.domain.errors import (
    CrawlInProgress,
    CrawlSuperseded,
    SourceAlreadyRegistered,
    SourceNotFound,
    StorageFailed,
)
from job_ingestor.domain.result import Err
from job_ingestor.domain.source import (
    CrawlSchedule,
    Source,
    SourceDraft,
    SourceKind,
    SourceSettings,
    schedule_after_success,
)
from job_ingestor.infrastructure.db.source_repository import SourceRepository

NOW = datetime(2026, 11, 25, 12, tzinfo=UTC)
LEASE = timedelta(minutes=15)


async def add(repository: SourceRepository, slug: str, next_crawl_at: datetime = NOW) -> Source:
    added = await repository.add(SourceDraft(SourceKind.LEVER, slug), next_crawl_at)
    assert added, added
    return added.value


async def test_add_round_trips_every_setting(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    settings = SourceSettings(
        location_filter="brno|prague",
        source_key="jobs.cz",
        page_urls=("https://acme.com/a", "https://acme.com/b"),
        max_pages=3,
    )
    draft = SourceDraft(SourceKind.JSONLD, "acme", settings, timedelta(hours=2))

    added = await repository.add(draft, NOW)
    fetched = await repository.get(added.unwrap().id)

    source = fetched.unwrap()
    assert source.settings == settings
    assert source.crawl_interval == timedelta(hours=2)
    assert source.enabled
    assert source.schedule == CrawlSchedule(NOW)
    assert source.key == "jobs.cz"


async def test_add_twice_reports_already_registered(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    await add(repository, "acme")

    duplicate = await repository.add(SourceDraft(SourceKind.LEVER, "acme"), NOW)

    assert duplicate == Err(SourceAlreadyRegistered(SourceKind.LEVER, "acme"))


async def test_get_and_set_enabled_report_unknown_source(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    assert await repository.get(404) == Err(SourceNotFound(404))
    assert await repository.set_enabled(404, False) == Err(SourceNotFound(404))


async def test_list_all_is_ordered_by_id(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    for slug in ("c", "a", "b"):
        await add(repository, slug)

    listed = (await repository.list_all()).unwrap()

    assert [source.slug for source in listed] == ["c", "a", "b"]


async def test_save_schedule_persists_every_field(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    source = await add(repository, "acme")
    schedule = CrawlSchedule(
        next_crawl_at=NOW + timedelta(hours=1),
        last_success_at=NOW,
        consecutive_failures=2,
        last_error="FetchFailed(...)",
        last_attempt_at=NOW,
        last_failure_at=NOW - timedelta(minutes=5),
        last_listed=12,
    )

    assert await repository.save_schedule(source.id, schedule)

    assert (await repository.get(source.id)).unwrap().schedule == schedule


async def test_disabled_sources_are_never_leased(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    source = await add(repository, "acme")
    disabled = await repository.set_enabled(source.id, False)

    assert disabled.unwrap().enabled is False
    assert (await repository.lease_due(NOW, LEASE, 10)).unwrap() == ()


async def test_lease_due_takes_oldest_first_and_moves_them_forward(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    late = await add(repository, "late", NOW - timedelta(minutes=1))
    early = await add(repository, "early", NOW - timedelta(hours=1))
    await add(repository, "future", NOW + timedelta(hours=1))

    leased = (await repository.lease_due(NOW, LEASE, 1)).unwrap()
    rest = (await repository.lease_due(NOW, LEASE, 10)).unwrap()

    assert [s.id for s in leased] == [early.id]
    assert [s.id for s in rest] == [late.id]
    assert leased[0].schedule.next_crawl_at == NOW + LEASE
    assert (await repository.lease_due(NOW, LEASE, 10)).unwrap() == ()


async def test_crawl_request_waits_for_the_lease_to_end(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    source = await add(repository, "acme")
    leased = (await repository.lease_due(NOW, LEASE, 10)).unwrap()
    assert leased[0].schedule.leased_until == NOW + LEASE

    refused = await repository.request_crawl(source.id, NOW + timedelta(minutes=1))
    assert refused == Err(CrawlInProgress(source.id, NOW + LEASE))

    done = schedule_after_success(leased[0].schedule, NOW, timedelta(hours=6), listed=3)
    assert await repository.save_schedule(source.id, done)
    requested = (await repository.request_crawl(source.id, NOW + timedelta(minutes=2))).unwrap()
    assert requested.schedule.next_crawl_at == NOW + timedelta(minutes=2)
    assert requested.schedule.leased_until is None
    assert await repository.request_crawl(99, NOW) == Err(SourceNotFound(99))


async def test_crawl_request_after_an_expired_lease_is_accepted(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    source = await add(repository, "acme")
    (await repository.lease_due(NOW, LEASE, 10)).unwrap()
    assert await repository.request_crawl(source.id, NOW + LEASE)


async def test_every_lease_gets_a_new_token(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    source = await add(repository, "acme")

    first = (await repository.lease_due(NOW, LEASE, 10)).unwrap()
    second = (await repository.lease_due(NOW + LEASE, LEASE, 10)).unwrap()

    assert source.schedule.lease_token == 0
    assert [s.schedule.lease_token for s in (*first, *second)] == [1, 2]


async def test_renew_lease_extends_the_current_lease(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    source = await add(repository, "acme")
    leased = (await repository.lease_due(NOW, LEASE, 10)).unwrap()[0]
    later = NOW + timedelta(minutes=20)

    renewed = await repository.renew_lease(source.id, leased.schedule.lease_token, later, LEASE)

    schedule = renewed.unwrap().schedule
    assert schedule.leased_until == schedule.next_crawl_at == later + LEASE
    assert schedule.lease_token == leased.schedule.lease_token
    assert (await repository.lease_due(later, LEASE, 10)).unwrap() == ()


async def test_renew_lease_refuses_a_replaced_or_finished_lease(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    source = await add(repository, "acme")
    first = (await repository.lease_due(NOW, LEASE, 10)).unwrap()[0].schedule
    second = (await repository.lease_due(NOW + LEASE, LEASE, 10)).unwrap()[0].schedule

    replaced = await repository.renew_lease(source.id, first.lease_token, NOW + LEASE, LEASE)
    done = schedule_after_success(second, NOW + LEASE, timedelta(hours=6), listed=1)
    assert await repository.save_schedule(source.id, done)
    finished = await repository.renew_lease(source.id, second.lease_token, NOW + LEASE, LEASE)

    assert replaced == Err(CrawlSuperseded(source.id, first.lease_token))
    assert finished == Err(CrawlSuperseded(source.id, second.lease_token))
    assert await repository.renew_lease(99, 1, NOW, LEASE) == Err(SourceNotFound(99))


async def test_saving_a_schedule_keeps_the_lease_token(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    source = await add(repository, "acme")
    leased = (await repository.lease_due(NOW, LEASE, 10)).unwrap()[0]

    await repository.save_schedule(source.id, replace(leased.schedule, lease_token=0))

    assert (await repository.get(source.id)).unwrap().schedule.lease_token == 1


async def test_concurrent_planners_never_lease_the_same_source(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    for index in range(20):
        await add(repository, f"company-{index}", NOW - timedelta(minutes=index))

    batches = await asyncio.gather(*(repository.lease_due(NOW, LEASE, 5) for _ in range(6)))

    leased = [source.id for batch in batches for source in batch.unwrap()]
    assert len(leased) == len(set(leased)) == 20


async def test_unreachable_database_is_a_storage_failure(engine: AsyncEngine) -> None:
    url = engine.url.set(port=1, database="nowhere")
    unreachable = create_async_engine(url, connect_args={"timeout": 2})
    repository = SourceRepository(unreachable)

    results = [
        await repository.get(1),
        await repository.list_all(),
        await repository.add(SourceDraft(SourceKind.LEVER, "acme"), NOW),
        await repository.save_schedule(1, CrawlSchedule(NOW)),
    ]

    await unreachable.dispose()
    assert all(isinstance(r, Err) and isinstance(r.error, StorageFailed) for r in results)


async def test_failure_schedule_survives_a_round_trip(engine: AsyncEngine) -> None:
    repository = SourceRepository(engine)
    source = await add(repository, "acme")
    failing = replace(source.schedule, consecutive_failures=3, last_error="x" * 500)

    await repository.save_schedule(source.id, failing)

    assert (await repository.get(source.id)).unwrap().schedule.last_error == "x" * 500
