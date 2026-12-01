import asyncio

import pytest

from job_ingestor.application.budget import CrawlBudget, crawl_budget, spending, within_budget


def budget_of(seconds: float) -> CrawlBudget:
    return CrawlBudget(asyncio.get_running_loop().time() + seconds)


async def test_without_a_budget_the_call_runs_to_its_end() -> None:
    async def slow() -> str:
        await asyncio.sleep(0.01)
        return "done"

    assert await within_budget(slow) == "done"


async def test_call_cut_off_by_the_deadline_gives_none() -> None:
    async def hanging() -> str:
        await asyncio.sleep(10)
        return "done"

    with spending(budget_of(0.02)):
        assert await within_budget(hanging) is None


async def test_nothing_is_called_once_the_deadline_has_passed() -> None:
    calls: list[str] = []

    async def call() -> str:
        calls.append("called")
        return "done"

    with spending(budget_of(-1)):
        assert await within_budget(call) is None
    assert calls == []


async def test_a_timeout_of_the_call_itself_is_not_the_deadline() -> None:
    async def timing_out() -> str:
        raise TimeoutError("upstream")

    with spending(budget_of(10)), pytest.raises(TimeoutError, match="upstream"):
        await within_budget(timing_out)


async def test_spending_sets_the_budget_for_its_block_only() -> None:
    budget = CrawlBudget(known=frozenset({"1"}))

    async def read() -> CrawlBudget:
        return crawl_budget()

    with spending(budget):
        assert crawl_budget() is budget
        assert await asyncio.create_task(read()) is budget

    assert crawl_budget() == CrawlBudget()
