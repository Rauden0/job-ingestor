import asyncio
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class CrawlBudget:
    """What the crawl in progress allows the adapter fetching for it.

    `fetch_until` is a time on the event loop's clock. Adapters that fetch page after page or
    item after item stop there and return what they have as an incomplete listing, which the
    crawl still publishes. `known` holds the ids of the source's postings the crawl has
    fingerprints for: an adapter may skip fetching their details again and list them in
    `Listing.unchanged` instead."""

    fetch_until: float | None = None
    known: frozenset[str] = frozenset()

    def expired(self) -> bool:
        return (
            self.fetch_until is not None and asyncio.get_running_loop().time() >= self.fetch_until
        )


UNLIMITED = CrawlBudget()

# Adapters are shared by the crawls a crawler runs at once, so the budget of each crawl travels
# with its task instead of through the adapter.
_current: ContextVar[CrawlBudget] = ContextVar("crawl_budget", default=UNLIMITED)


def crawl_budget() -> CrawlBudget:
    return _current.get()


@contextmanager
def spending(budget: CrawlBudget) -> Iterator[None]:
    token = _current.set(budget)
    try:
        yield
    finally:
        _current.reset(token)


async def within_budget[T](call: Callable[[], Awaitable[T]]) -> T | None:
    """The result of `call`, or None when the crawl's fetch deadline passes first."""
    budget = crawl_budget()
    if budget.fetch_until is None:
        return await call()
    if budget.expired():
        return None
    deadline = asyncio.timeout_at(budget.fetch_until)
    try:
        async with deadline:
            return await call()
    except TimeoutError:
        if deadline.expired():
            return None
        raise
