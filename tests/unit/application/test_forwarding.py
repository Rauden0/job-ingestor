import asyncio
import logging

import pytest

from job_ingestor.application.forwarding import (
    BreakerState,
    CircuitBreaker,
    ForwardToMatcher,
    RateLimiter,
    pause_after,
)
from job_ingestor.domain.errors import (
    DeliveryFailed,
    DeliveryRejected,
    DeliveryUnauthorized,
    ForwardingPaused,
)
from job_ingestor.domain.result import Err, Ok, Result
from tests.defaults import BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S
from tests.unit.fakes import FakeTimer, ScriptedJobMatcher

DOWN = DeliveryFailed(None, "ConnectError: refused")
STILL_DOWN = Err(DeliveryFailed(503, "starting"))
REFUSED = DeliveryUnauthorized(401, "invalid ingest token")


def breaker_with(probes: int = 0) -> tuple[CircuitBreaker, ScriptedJobMatcher, FakeTimer]:
    matcher = ScriptedJobMatcher(probes=[STILL_DOWN] * probes)
    timer = FakeTimer()
    return (
        CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S),
        matcher,
        timer,
    )


async def pause_before_probe(breaker: CircuitBreaker, timer: FakeTimer) -> float:
    """How long an open breaker waits before it probes."""
    slept = len(timer.slept)
    assert await breaker.wait_closed(10_000)
    return timer.slept[slept]


def test_pause_doubles_and_is_capped() -> None:
    assert [pause_after(n, 5.0, 300.0) for n in range(8)] == [5, 10, 20, 40, 80, 160, 300, 300]


def test_pause_stays_capped_after_days_of_failures() -> None:
    assert pause_after(10_000, 5.0, 300.0) == 300


async def test_closed_breaker_lets_requests_through_immediately() -> None:
    breaker, matcher, timer = breaker_with()
    assert await breaker.wait_closed(60)
    assert timer.slept == []
    assert matcher.probed == 0


async def test_failure_opens_the_breaker_for_five_seconds() -> None:
    breaker, _, timer = breaker_with()

    breaker.record_failure(DOWN)

    assert breaker.state is BreakerState.OPEN
    assert await pause_before_probe(breaker, timer) == 5


async def test_breaker_closes_after_pause_when_health_check_passes() -> None:
    breaker, matcher, timer = breaker_with()
    breaker.record_failure(DOWN)

    assert await breaker.wait_closed(600)

    assert timer.slept == [5]
    assert matcher.probed == 1
    assert breaker.state is BreakerState.CLOSED


async def test_failing_probes_double_the_pause_until_health_returns() -> None:
    breaker, matcher, timer = breaker_with(probes=3)
    breaker.record_failure(DOWN)

    assert await breaker.wait_closed(600)

    assert timer.slept == [5, 10, 20, 40]
    assert matcher.probed == 4


async def test_pause_is_capped_at_five_minutes() -> None:
    breaker, _, timer = breaker_with(probes=8)
    breaker.record_failure(DOWN)

    assert await breaker.wait_closed(10_000)

    assert timer.slept == [5, 10, 20, 40, 80, 160, 300, 300, 300]


async def test_longer_retry_after_is_honoured() -> None:
    breaker, _, timer = breaker_with()
    breaker.record_failure(DeliveryFailed(503, "busy", retry_after_s=120))
    assert await pause_before_probe(breaker, timer) == 120


async def test_shorter_retry_after_keeps_the_backoff() -> None:
    breaker, _, timer = breaker_with()
    breaker.record_failure(DeliveryFailed(429, "slow down", retry_after_s=1))
    assert await pause_before_probe(breaker, timer) == 5


async def test_retry_after_from_failed_probe_is_honoured() -> None:
    matcher = ScriptedJobMatcher(probes=[Err(DeliveryFailed(503, "busy", retry_after_s=90))])
    timer = FakeTimer()
    breaker = CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S)
    breaker.record_failure(DOWN)

    assert await breaker.wait_closed(600)

    assert timer.slept == [5, 90]


async def test_backoff_keeps_doubling_after_a_probe_closes_the_breaker() -> None:
    """A probe passing does not prove ingest works; only a delivered event does."""
    breaker, _, timer = breaker_with(probes=2)
    breaker.record_failure(DOWN)
    await breaker.wait_closed(600)

    breaker.record_failure(DOWN)

    assert await pause_before_probe(breaker, timer) == 40


async def test_backoff_starts_over_after_a_delivered_event() -> None:
    breaker, _, timer = breaker_with(probes=2)
    breaker.record_failure(DOWN)
    await breaker.wait_closed(600)

    breaker.record_success()
    breaker.record_failure(DOWN)

    assert await pause_before_probe(breaker, timer) == 5
    assert breaker.recovering


async def test_refused_token_from_the_probe_keeps_the_breaker_open(
    caplog: pytest.LogCaptureFixture,
) -> None:
    matcher = ScriptedJobMatcher(probes=[Err(REFUSED)] * 3)
    timer = FakeTimer()
    breaker = CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S)
    breaker.record_failure(DOWN)

    with caplog.at_level(logging.INFO):
        assert not await breaker.wait_closed(30)
        assert breaker.state is BreakerState.OPEN
        assert await breaker.wait_closed(10_000)

    assert timer.slept == [5, 10, 15, 5, 40]
    assert matcher.probed == 4
    errors = [r.getMessage() for r in caplog.records if r.levelno == logging.ERROR]
    assert len(errors) == 3
    assert all("refuses the ingest token (401: invalid ingest token)" in e for e in errors)


async def test_wait_gives_up_after_max_wait() -> None:
    breaker, _, timer = breaker_with(probes=100)
    breaker.record_failure(DOWN)

    assert not await breaker.wait_closed(30)

    assert sum(timer.slept) == 30
    assert breaker.state is BreakerState.OPEN


async def test_state_changes_are_logged(caplog: pytest.LogCaptureFixture) -> None:
    breaker, _, _ = breaker_with(probes=1)
    with caplog.at_level(logging.INFO):
        breaker.record_failure(DOWN)
        await breaker.wait_closed(600)
    messages = [(r.levelname, r.getMessage()) for r in caplog.records]
    assert [level for level, _ in messages] == ["WARNING", "INFO", "WARNING", "INFO", "INFO"]
    assert "paused for 5s" in messages[0][1]
    assert "paused for 10s" in messages[2][1]
    assert "circuit closed" in messages[-1][1]


async def test_rate_limiter_spaces_requests() -> None:
    timer = FakeTimer()
    limiter = RateLimiter(2, timer)

    for _ in range(3):
        await limiter.acquire()

    assert timer.slept == [0.5, 0.5]


async def test_rate_limiter_does_not_wait_after_a_quiet_period() -> None:
    timer = FakeTimer()
    limiter = RateLimiter(2, timer)
    await limiter.acquire()
    timer.now += 10

    await limiter.acquire()

    assert timer.slept == []


def forwarder(
    matcher: ScriptedJobMatcher, timer: FakeTimer, max_hold_s: float = 900
) -> tuple[ForwardToMatcher, CircuitBreaker]:
    breaker = CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S)
    limiter = RateLimiter(1000, timer)
    return ForwardToMatcher(matcher, breaker, limiter, timer, 1, max_hold_s), breaker


async def test_forward_sends_when_healthy() -> None:
    matcher = ScriptedJobMatcher()
    forward, _ = forwarder(matcher, FakeTimer())

    assert await forward.execute("/ingest/postings", b"{}") == Ok(None)

    assert matcher.sent == [("/ingest/postings", b"{}")]


async def test_transient_failure_pauses_every_later_send_until_healthy() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DOWN)], probes=[STILL_DOWN])
    timer = FakeTimer()
    forward, breaker = forwarder(matcher, timer)

    assert await forward.execute("/ingest/postings", b"1") == Err(DOWN)
    assert breaker.state is BreakerState.OPEN
    assert await forward.execute("/ingest/listings", b"2") == Ok(None)

    assert timer.slept[:2] == [5, 10]
    assert matcher.probed == 2
    assert [body for _, body in matcher.sent] == [b"1", b"2"]


async def test_rejection_does_not_open_the_breaker() -> None:
    rejected = DeliveryRejected(422, "title missing")
    matcher = ScriptedJobMatcher(sends=[Err(rejected)])
    forward, breaker = forwarder(matcher, FakeTimer())

    assert await forward.execute("/ingest/postings", b"{}") == Err(rejected)

    assert breaker.state is BreakerState.CLOSED


async def test_forward_gives_message_back_when_matcher_stays_down() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DOWN)], probes=[STILL_DOWN] * 100)
    forward, _ = forwarder(matcher, FakeTimer(), max_hold_s=60)
    await forward.execute("/ingest/postings", b"1")

    result = await forward.execute("/ingest/postings", b"2")

    assert result == Err(ForwardingPaused(60))
    assert len(matcher.sent) == 1


async def test_outage_the_probe_cannot_see_holds_events_and_keeps_doubling_the_pause() -> None:
    """JI-DEV-01: JobMatcher answers its probe but every POST fails. Only the first event,
    sent while all was well, may use up a retry; the others are held, then given back."""
    matcher = ScriptedJobMatcher(sends=[STILL_DOWN] * 100)
    timer = FakeTimer()
    forward, breaker = forwarder(matcher, timer, max_hold_s=900)

    first = await forward.execute("/ingest/postings", b"1")
    second = await forward.execute("/ingest/postings", b"2")

    assert first == STILL_DOWN
    assert second == Err(ForwardingPaused(900))
    assert timer.slept == [5, 10, 20, 40, 80, 160, 300, 285]
    assert [body for _, body in matcher.sent] == [b"1"] + [b"2"] * 7
    assert breaker.state is BreakerState.OPEN


async def test_event_held_while_recovering_is_sent_again_once_the_breaker_closes() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DOWN), Err(DOWN)])
    timer = FakeTimer()
    forward, breaker = forwarder(matcher, timer)
    await forward.execute("/ingest/postings", b"1")

    assert await forward.execute("/ingest/postings", b"2") == Ok(None)

    assert [body for _, body in matcher.sent] == [b"1", b"2", b"2"]
    assert timer.slept == [5, 10]
    assert not breaker.recovering


async def test_retry_after_of_a_503_sets_the_pause_while_recovering() -> None:
    busy = DeliveryFailed(503, "database restarting", retry_after_s=120)
    matcher = ScriptedJobMatcher(sends=[Err(DOWN), Err(busy)])
    timer = FakeTimer()
    forward, _ = forwarder(matcher, timer)
    await forward.execute("/ingest/postings", b"1")

    assert await forward.execute("/ingest/postings", b"2") == Ok(None)

    assert timer.slept == [5, 120]


@pytest.mark.parametrize("status", [401, 403])
async def test_refused_token_on_a_post_stops_forwarding_and_holds_the_event(
    status: int, caplog: pytest.LogCaptureFixture
) -> None:
    refused = DeliveryUnauthorized(status, "invalid ingest token")
    matcher = ScriptedJobMatcher(sends=[Err(refused)], probes=[Err(refused)] * 100)
    timer = FakeTimer()
    forward, breaker = forwarder(matcher, timer, max_hold_s=60)

    result = await forward.execute("/ingest/postings", b"1")

    assert result == Err(ForwardingPaused(60))
    assert len(matcher.sent) == 1
    assert matcher.probed == 3
    assert breaker.state is BreakerState.OPEN
    assert any(
        r.levelno == logging.ERROR and "refuses the ingest token" in r.getMessage()
        for r in caplog.records
    )


async def test_forwarding_resumes_once_jobmatcher_accepts_the_token_again() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(REFUSED)], probes=[Err(REFUSED)] * 2)
    timer = FakeTimer()
    forward, breaker = forwarder(matcher, timer)

    assert await forward.execute("/ingest/postings", b"1") == Ok(None)

    assert [body for _, body in matcher.sent] == [b"1", b"1"]
    assert timer.slept == [5, 10, 20]
    assert breaker.state is BreakerState.CLOSED
    assert not breaker.recovering


async def test_events_delivered_together_give_up_within_one_hold() -> None:
    """JI-D03: the event waiting for the slot must not start its hold only when the first
    gives up; that left it unacked for two holds, past RabbitMQ's consumer timeout. (The
    second is delivered 5 s later on the fake clock: it starts after the first's first pause.)
    """
    matcher = ScriptedJobMatcher(sends=[Err(DOWN)], probes=[STILL_DOWN] * 100)
    timer = FakeTimer()
    forward, _ = forwarder(matcher, timer, max_hold_s=900)
    await forward.execute("/ingest/postings", b"0")
    delivered_at = timer.now

    first, second = await asyncio.gather(
        forward.execute("/ingest/postings", b"1"), forward.execute("/ingest/listings", b"2")
    )

    assert first == second == Err(ForwardingPaused(900))
    assert timer.now - delivered_at == 905
    assert [body for _, body in matcher.sent] == [b"0"]


async def test_event_that_waits_out_its_hold_for_a_slot_is_given_back() -> None:
    class Hanging(ScriptedJobMatcher):
        async def send(self, path: str, body: bytes) -> Result[None, DeliveryFailed]:
            self.sent.append((path, body))
            await asyncio.sleep(10)
            return Ok(None)

    matcher = Hanging()
    forward, _ = forwarder(matcher, FakeTimer(), max_hold_s=0.05)
    sending = asyncio.create_task(forward.execute("/ingest/postings", b"1"))
    await asyncio.sleep(0)

    waiting = await forward.execute("/ingest/postings", b"2")

    sending.cancel()
    assert waiting == Err(ForwardingPaused(0.05))
    assert [body for _, body in matcher.sent] == [b"1"]


async def test_rate_limiter_wait_counts_against_the_hold() -> None:
    matcher = ScriptedJobMatcher()
    timer = FakeTimer()
    breaker = CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S)
    forward = ForwardToMatcher(matcher, breaker, RateLimiter(0.01, timer), timer, 1, 50)
    assert await forward.execute("/ingest/postings", b"1") == Ok(None)

    second = await forward.execute("/ingest/postings", b"2")

    assert second == Err(ForwardingPaused(50))
    assert [body for _, body in matcher.sent] == [b"1"]


async def test_a_huge_retry_after_pauses_no_longer_than_the_longest_backoff() -> None:
    breaker, _, timer = breaker_with()
    day = DeliveryFailed(503, "busy", retry_after_s=86_400)

    breaker.record_failure(day)
    breaker.record_failure(day)  # a second failure while open extends it by no more

    assert await pause_before_probe(breaker, timer) == 300
