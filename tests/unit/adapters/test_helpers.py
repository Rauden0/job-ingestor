import asyncio
from collections.abc import Awaitable, Callable, Mapping

from job_ingestor.application.budget import CrawlBudget, spending
from job_ingestor.domain.errors import FetchFailed, RateLimited
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.infrastructure.adapters.helpers import (
    Batch,
    Collected,
    OffsetPage,
    Workplace,
    collect_each,
    collect_offset_pages,
    collect_pages,
    remote_location,
    workplace_location,
)

type Fetch = Result[int, FetchFailed | RateLimited]


def scripted(results: Mapping[int, Fetch], calls: list[int]) -> Callable[[int], Awaitable[Fetch]]:
    async def fetch(item: int) -> Fetch:
        calls.append(item)
        return results.get(item, Ok(item * 10))

    return fetch


async def test_collect_each_leaves_out_failed_items_and_marks_incomplete() -> None:
    calls: list[int] = []
    result = await collect_each([1, 2, 3], scripted({2: Err(FetchFailed("u", 500, ""))}, calls))
    assert result == Ok(Collected((10, 30), complete=False))


async def test_collect_each_leaves_out_gone_items_and_stays_complete() -> None:
    calls: list[int] = []
    gone = {2: Err(FetchFailed("u", 404, "")), 3: Err(FetchFailed("u", 410, ""))}
    result = await collect_each([1, 2, 3, 4], scripted(gone, calls))
    assert result == Ok(Collected((10, 40), complete=True))


async def test_collect_each_with_gone_and_failed_items_is_incomplete() -> None:
    calls: list[int] = []
    errors = {2: Err(FetchFailed("u", 404, "")), 3: Err(FetchFailed("u", None, "timeout"))}
    result = await collect_each([1, 2, 3], scripted(errors, calls))
    assert result == Ok(Collected((10,), complete=False))


async def test_collect_each_of_lists_counts_a_missing_one_as_a_failure() -> None:
    calls: list[int] = []
    gone = {2: Err(FetchFailed("u", 404, ""))}
    result = await collect_each([1, 2], scripted(gone, calls), missing_is_failure=True)
    assert result == Ok(Collected((10,), complete=False))


async def test_collect_each_fails_when_every_item_is_gone() -> None:
    error = FetchFailed("u", 404, "")
    calls: list[int] = []
    assert await collect_each([1], scripted({1: Err(error)}, calls)) == Err(error)


async def test_collect_each_fails_when_every_item_fails() -> None:
    error = FetchFailed("u", 500, "")
    calls: list[int] = []
    result = await collect_each([1, 2], scripted({1: Err(error), 2: Err(error)}, calls))
    assert result == Err(error)


async def test_collect_each_stops_at_the_first_rate_limit() -> None:
    calls: list[int] = []
    limited = RateLimited("u", 30.0)
    result = await collect_each([1, 2, 3], scripted({2: Err(limited)}, calls))
    assert result == Err(limited)
    assert calls == [1, 2]


async def test_collect_each_of_nothing_is_complete() -> None:
    nothing: list[int] = []
    assert await collect_each(nothing, scripted({}, [])) == Ok(Collected((), complete=True))


def offset_pages(
    pages: dict[int, OffsetPage[int]], offsets: list[int]
) -> Callable[[int], Awaitable[Result[OffsetPage[int], FetchFailed]]]:
    async def fetch(offset: int) -> Result[OffsetPage[int], FetchFailed]:
        offsets.append(offset)
        return Ok(pages.get(offset, OffsetPage((), 0)))

    return fetch


async def test_offset_pages_stop_at_the_total_reported_on_the_first_page_only() -> None:
    offsets: list[int] = []
    pages = {0: OffsetPage((1, 2), total=4), 2: OffsetPage((3, 4), total=0)}
    result = await collect_offset_pages(offset_pages(pages, offsets), page_size=2, max_pages=5)
    assert result == Ok(Collected((1, 2, 3, 4), complete=True))
    assert offsets == [0, 2]


async def test_offset_pages_without_total_run_until_a_short_page() -> None:
    offsets: list[int] = []
    pages = {0: OffsetPage((1, 2), total=0), 2: OffsetPage((3,), total=0)}
    result = await collect_offset_pages(offset_pages(pages, offsets), page_size=2, max_pages=5)
    assert result == Ok(Collected((1, 2, 3), complete=True))


async def test_offset_pages_cut_by_max_pages_are_incomplete() -> None:
    offsets: list[int] = []
    pages = {0: OffsetPage((1, 2), total=0), 2: OffsetPage((3, 4), total=0)}
    result = await collect_offset_pages(offset_pages(pages, offsets), page_size=2, max_pages=2)
    assert result == Ok(Collected((1, 2, 3, 4), complete=False))


async def test_collect_pages_passes_a_failed_page_through() -> None:
    error = FetchFailed("u", 503, "")

    async def fetch(number: int) -> Result[Batch[int], FetchFailed]:
        return Ok(Batch((number,), last=False)) if number == 0 else Err(error)

    assert await collect_pages(fetch, max_pages=3) == Err(error)


def slow(results: list[int]) -> Callable[[int], Awaitable[Fetch]]:
    async def fetch(item: int) -> Fetch:
        if item >= 3:
            await asyncio.sleep(10)
        results.append(item)
        return Ok(item * 10)

    return fetch


async def test_collect_each_returns_what_it_has_at_the_fetch_deadline() -> None:
    fetched: list[int] = []
    with spending(CrawlBudget(asyncio.get_running_loop().time() + 0.05)):
        result = await collect_each([1, 2, 3, 4], slow(fetched))
    assert result == Ok(Collected((10, 20), complete=False))
    assert fetched == [1, 2]


async def test_collect_pages_returns_what_it_has_at_the_fetch_deadline() -> None:
    async def fetch(number: int) -> Result[Batch[int], FetchFailed]:
        if number == 2:
            await asyncio.sleep(10)
        return Ok(Batch((number,), last=False))

    with spending(CrawlBudget(asyncio.get_running_loop().time() + 0.05)):
        result = await collect_pages(fetch, max_pages=5)
    assert result == Ok(Collected((0, 1), complete=False))


async def test_collect_pages_with_an_incomplete_earlier_page_is_incomplete() -> None:
    async def fetch(number: int) -> Result[Batch[int], FetchFailed]:
        return Ok(Batch((number,), last=number == 1, complete=number != 0))

    assert await collect_pages(fetch, max_pages=3) == Ok(Collected((0, 1), complete=False))


def test_remote_location_has_one_format() -> None:
    assert remote_location("Brno", remote=False) == "Brno"
    assert remote_location(None, remote=None) is None
    assert remote_location("Brno, CZ", remote=True) == "Brno, CZ (remote)"
    assert remote_location(None, remote=True) == "Remote"


def test_workplace_location_labels_hybrid_like_remote() -> None:
    assert workplace_location("Brno", Workplace.HYBRID) == "Brno (hybrid)"
    assert workplace_location(None, Workplace.HYBRID) == "Hybrid"
    assert workplace_location("Brno", Workplace.REMOTE) == remote_location("Brno", remote=True)
    assert workplace_location("Brno", Workplace.ONSITE) == "Brno"
