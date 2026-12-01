import asyncio
from enum import StrEnum

from job_ingestor.application.ports import JobMatcher, Timer
from job_ingestor.domain.errors import (
    DeliveryFailed,
    DeliveryRejected,
    DeliveryUnauthorized,
    ForwardingPaused,
    ProbeError,
)
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.log import get_logger

# Far larger exponents overflow a float.
MAX_DOUBLINGS = 32

log = get_logger(__name__)

type ForwardError = DeliveryRejected | DeliveryFailed | ForwardingPaused


class BreakerState(StrEnum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half-open"


def pause_after(opened: int, first_s: float, max_s: float) -> float:
    return min(first_s * 2.0 ** min(opened, MAX_DOUBLINGS), max_s)


class CircuitBreaker:
    """Stops all forwarding after a failed delivery. After the pause it probes JobMatcher's
    ingest readiness, which checks its database, its embedder and our token, and resumes only
    when that answers 200. Every failure, of a probe or of a POST, doubles the pause; only an
    event JobMatcher accepts starts the back-off over. A refused token keeps the breaker open
    until a probe passes with that token."""

    def __init__(
        self,
        matcher: JobMatcher,
        timer: Timer,
        first_pause_s: float,
        max_pause_s: float,
    ) -> None:
        self._matcher = matcher
        self._timer = timer
        self._first_pause_s = first_pause_s
        self._max_pause_s = max_pause_s
        self._state = BreakerState.CLOSED
        self._opened = 0
        self._resume_at = 0.0
        self._probing = asyncio.Lock()

    @property
    def state(self) -> BreakerState:
        return self._state

    @property
    def recovering(self) -> bool:
        """Something failed since JobMatcher last accepted an event, so a failed POST now
        tells nothing about the event that was sent."""
        return self._opened > 0

    async def wait_closed(self, max_wait_s: float) -> bool:
        give_up_at = self._timer.monotonic() + max_wait_s
        while self._state is not BreakerState.CLOSED:
            now = self._timer.monotonic()
            if now >= give_up_at:
                return False
            if now < self._resume_at:
                await self._timer.sleep(min(self._resume_at, give_up_at) - now)
                continue
            await self._probe()
        return True

    def record_success(self) -> None:
        if self._opened:
            log.info("JobMatcher accepted an event: the back-off starts over")
        self._opened = 0

    def record_failure(self, error: ProbeError) -> None:
        if self._state is BreakerState.CLOSED:
            self._open(error)
            return
        asked_s = self._asked_pause_s(error)
        if asked_s:
            self._resume_at = max(self._resume_at, self._timer.monotonic() + asked_s)

    def _asked_pause_s(self, error: ProbeError) -> float:
        """The pause a `Retry-After` asks for, never longer than the longest of our own: one
        huge value or far-off date must not stop forwarding for days."""
        if not isinstance(error, DeliveryFailed):
            return 0.0
        return min(error.retry_after_s or 0.0, self._max_pause_s)

    async def _probe(self) -> None:
        async with self._probing:
            if self._state is BreakerState.CLOSED or self._timer.monotonic() < self._resume_at:
                return
            self._state = BreakerState.HALF_OPEN
            log.info("circuit half-open: probing whether JobMatcher is ready to ingest")
            ready = await self._matcher.ready()
            if not ready:
                self._open(ready.error)
                return
            self._state = BreakerState.CLOSED
            log.info("circuit closed: JobMatcher is ready to ingest, forwarding resumes")

    def _open(self, error: ProbeError) -> None:
        pause_s = pause_after(self._opened, self._first_pause_s, self._max_pause_s)
        pause_s = max(pause_s, self._asked_pause_s(error))
        self._opened += 1
        self._state = BreakerState.OPEN
        self._resume_at = self._timer.monotonic() + pause_s
        if isinstance(error, DeliveryUnauthorized):
            log.error(
                "circuit open: JobMatcher refuses the ingest token (%d: %s); forwarding stays "
                "stopped until it accepts JOBMATCHER_INGEST_TOKEN, next probe in %.0fs",
                error.status,
                error.reason,
                pause_s,
            )
            return
        log.warning(
            "circuit open: JobMatcher %s (%s), forwarding paused for %.0fs",
            error.status or "unreachable",
            error.reason,
            pause_s,
        )


class RateLimiter:
    def __init__(self, rate_per_s: float, timer: Timer) -> None:
        self._interval_s = 1.0 / rate_per_s
        self._timer = timer
        self._next_at = 0.0
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now = self._timer.monotonic()
            if now < self._next_at:
                await self._timer.sleep(self._next_at - now)
            self._next_at = max(now, self._next_at) + self._interval_s


class ForwardToMatcher:
    """Sends one event to JobMatcher, no faster than the rate limit, never more than
    `concurrency` at once, and not at all while the circuit breaker is open.

    A failure that is not the event's own holds the event, and it is sent again once the
    breaker closes: a refused token, or any failure before JobMatcher accepted an event again
    after the breaker opened. An event held longer than `max_hold_s` is given back
    (`ForwardingPaused`), so waiting out an outage never uses up its retries."""

    def __init__(
        self,
        matcher: JobMatcher,
        breaker: CircuitBreaker,
        limiter: RateLimiter,
        timer: Timer,
        concurrency: int,
        max_hold_s: float,
    ) -> None:
        self._matcher = matcher
        self._breaker = breaker
        self._limiter = limiter
        self._timer = timer
        self._slots = asyncio.Semaphore(concurrency)
        self._max_hold_s = max_hold_s

    async def execute(self, path: str, body: bytes) -> Result[None, ForwardError]:
        """The hold starts here, when the event is delivered: the wait for a free slot and for
        the rate limiter count against it, so the event is never unacked for much longer than
        `max_hold_s` (the RabbitMQ consumer timeout would close the channel)."""
        give_up_at = self._timer.monotonic() + self._max_hold_s
        if not await self._take_slot(give_up_at):
            return Err(ForwardingPaused(self._max_hold_s))
        try:
            return await self._forward(path, body, give_up_at)
        finally:
            self._slots.release()

    async def _forward(
        self, path: str, body: bytes, give_up_at: float
    ) -> Result[None, ForwardError]:
        while await self._admitted(give_up_at):
            recovering = self._breaker.recovering
            sent = await self._matcher.send(path, body)
            if isinstance(sent, Ok):
                self._breaker.record_success()
                return sent
            if isinstance(sent.error, DeliveryRejected):
                return Err(sent.error)
            self._breaker.record_failure(sent.error)
            if isinstance(sent.error, DeliveryFailed) and not recovering:
                return Err(sent.error)
        return Err(ForwardingPaused(self._max_hold_s))

    async def _take_slot(self, give_up_at: float) -> bool:
        remaining = give_up_at - self._timer.monotonic()
        if remaining <= 0:
            return False
        try:
            async with asyncio.timeout(remaining):
                await self._slots.acquire()
        except TimeoutError:
            return False
        return True

    async def _admitted(self, give_up_at: float) -> bool:
        while self._timer.monotonic() < give_up_at and await self._breaker.wait_closed(
            give_up_at - self._timer.monotonic()
        ):
            await self._limiter.acquire()
            if self._breaker.state is BreakerState.CLOSED and self._timer.monotonic() < give_up_at:
                return True
        return False
