import gzip
from typing import cast

import pytest
from aio_pika.abc import AbstractIncomingMessage, AbstractRobustConnection

from job_ingestor.application.forwarding import CircuitBreaker, ForwardToMatcher, RateLimiter
from job_ingestor.application.undelivered import ForgetUndeliveredPosting
from job_ingestor.domain.errors import (
    DeliveryFailed,
    DeliveryRejected,
    DeliveryUnauthorized,
    StorageFailed,
)
from job_ingestor.domain.posting import Posting, PostingRef
from job_ingestor.domain.result import Err, Result
from job_ingestor.domain.source import SourceKind, SourceSettings
from job_ingestor.entrypoints.repeater import GiveBack, RepeaterConsumer, consume_on_own_channel
from job_ingestor.entrypoints.shutdown import Consumers
from job_ingestor.infrastructure.rabbitmq.compression import encode_body
from job_ingestor.infrastructure.rabbitmq.messages import job_discovered
from job_ingestor.infrastructure.rabbitmq.redelivery import DeadLetter, Redeliverer, Retry
from tests.defaults import (
    BREAKER_FIRST_PAUSE_S,
    BREAKER_MAX_PAUSE_S,
    CANCEL_TIMEOUT_S,
    RETRY_DELAYS_S,
)
from tests.unit.adapters.support import make_source
from tests.unit.fakes import (
    NOW,
    BrokenExchange,
    CapturingExchange,
    FakeIncomingMessage,
    FakeTimer,
    InMemoryFingerprintStore,
    ScriptedJobMatcher,
)

QUEUE = "repeater.job.discovered"
POSTING = job_discovered(
    make_source(SourceKind.GREENHOUSE),
    Posting("7", "https://acme.com/7", "Nurse", "acme", "Brno", "<p>care</p>"),
    NOW,
).body


class ExplodingMatcher(ScriptedJobMatcher):
    async def send(self, path: str, body: bytes) -> Err[DeliveryFailed]:
        raise RuntimeError("bug")


def consumer_for(
    matcher: ScriptedJobMatcher, max_hold_s: float = 900
) -> tuple[RepeaterConsumer, CapturingExchange, CapturingExchange]:
    timer = FakeTimer()
    forward = ForwardToMatcher(
        matcher,
        CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S),
        RateLimiter(1000, timer),
        timer,
        1,
        max_hold_s,
    )
    retry, dead_letter = CapturingExchange(), CapturingExchange()
    redeliverer = Redeliverer(retry, dead_letter, QUEUE, RETRY_DELAYS_S)
    return RepeaterConsumer(forward, redeliverer, "/ingest/postings"), retry, dead_letter


async def handled(consumer: RepeaterConsumer, message: FakeIncomingMessage) -> None:
    await consumer.handle(cast(AbstractIncomingMessage, message))


async def test_gzipped_event_is_forwarded_as_plain_json() -> None:
    matcher = ScriptedJobMatcher()
    consumer, _, _ = consumer_for(matcher)

    outcome = await consumer.forward(gzip.compress(POSTING), "gzip")

    assert outcome is None
    assert matcher.sent == [("/ingest/postings", POSTING)]


async def test_delivered_event_is_acked() -> None:
    consumer, retry, dead_letter = consumer_for(ScriptedJobMatcher())
    message = FakeIncomingMessage(POSTING)

    await handled(consumer, message)

    assert message.settled == "ack"
    assert retry.sent == dead_letter.sent == []


async def test_rejected_event_is_dead_lettered_with_jobmatchers_answer() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryRejected(422, "title missing"))])
    consumer, _, dead_letter = consumer_for(matcher)
    message = FakeIncomingMessage(POSTING)

    await handled(consumer, message)

    [(routing_key, dead)] = dead_letter.sent
    assert routing_key == "repeater.job.discovered.dlq"
    assert dead.headers["x-error"] == "JobMatcher 422: title missing"
    assert message.settled == "ack"


async def test_transient_failure_is_retried_later() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryFailed(503, "indexing failed"))])
    consumer, retry, _ = consumer_for(matcher)

    await handled(consumer, FakeIncomingMessage(POSTING))

    [(routing_key, retried)] = retry.sent
    assert routing_key == "repeater.job.discovered.1"
    assert retried.headers["x-error"] == "JobMatcher 503: indexing failed"


async def test_conflict_is_retried_not_dead_lettered() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryFailed(409, "locked"))])
    consumer, retry, dead_letter = consumer_for(matcher)

    await handled(consumer, FakeIncomingMessage(POSTING))

    assert [key for key, _ in retry.sent] == ["repeater.job.discovered.1"]
    assert dead_letter.sent == []


@pytest.mark.parametrize("status", [401, 403])
async def test_refused_token_holds_the_event_instead_of_retrying_or_dead_lettering(
    status: int,
) -> None:
    refused = Err(DeliveryUnauthorized(status, "invalid ingest token"))
    matcher = ScriptedJobMatcher(sends=[refused], probes=[refused] * 100)
    consumer, retry, default = consumer_for(matcher, max_hold_s=60)
    message = FakeIncomingMessage(POSTING)
    message.message_id = "event-1"

    await handled(consumer, message)

    assert message.settled == "ack"
    assert retry.sent == []
    [(routing_key, held)] = default.sent
    assert routing_key == QUEUE
    assert (held.message_id, held.headers) == ("event-1", {"x-attempt": 0})


async def test_outage_behind_a_passing_probe_hands_events_back_without_retries() -> None:
    down = Err(DeliveryFailed(503, "database down"))
    consumer, retry, default = consumer_for(ScriptedJobMatcher(sends=[down] * 100))

    for _ in range(3):
        await handled(consumer, FakeIncomingMessage(POSTING))

    assert [key for key, _ in retry.sent] == ["repeater.job.discovered.1"]
    assert [key for key, _ in default.sent] == [QUEUE, QUEUE]


async def test_unreachable_matcher_is_retried_later() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryFailed(None, "ConnectError"))])
    consumer, _, _ = consumer_for(matcher)
    assert await consumer.forward(POSTING) == Retry("JobMatcher unreachable: ConnectError")


async def test_undecodable_event_is_dead_lettered_without_sending() -> None:
    matcher = ScriptedJobMatcher()
    consumer, _, _ = consumer_for(matcher)

    outcome = await consumer.forward(b"not gzip", "gzip")

    assert isinstance(outcome, DeadLetter)
    assert matcher.sent == []


async def test_event_is_handed_back_without_using_a_retry_while_matcher_is_down() -> None:
    down = Err(DeliveryFailed(None, "ConnectError"))
    matcher = ScriptedJobMatcher(sends=[down], probes=[down] * 100)
    consumer, retry, default = consumer_for(matcher, max_hold_s=60)
    await consumer.forward(POSTING)
    message = FakeIncomingMessage(POSTING)
    message.message_id = "event-1"
    message.headers = {"x-attempt": 2, "x-error": "earlier"}

    await handled(consumer, message)

    assert message.settled == "ack"
    assert retry.sent == []
    assert len(matcher.sent) == 1
    [(routing_key, republished)] = default.sent
    assert routing_key == QUEUE
    assert republished.body == POSTING
    assert republished.message_id == "event-1"
    assert republished.headers == {"x-attempt": 2, "x-error": "earlier"}


async def test_handed_back_event_stays_queued_when_the_broker_refuses_it() -> None:
    down = Err(DeliveryFailed(None, "ConnectError"))
    matcher = ScriptedJobMatcher(sends=[down], probes=[down] * 100)
    timer = FakeTimer()
    forward = ForwardToMatcher(
        matcher,
        CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S),
        RateLimiter(1000, timer),
        timer,
        1,
        60,
    )
    consumer = RepeaterConsumer(
        forward,
        Redeliverer(BrokenExchange(), BrokenExchange(), QUEUE, RETRY_DELAYS_S),
        "/ingest/postings",
    )
    await consumer.forward(POSTING)
    message = FakeIncomingMessage(POSTING)

    await handled(consumer, message)

    assert message.settled == "nack requeue=True"


async def test_paused_forward_reports_give_back() -> None:
    down = Err(DeliveryFailed(None, "ConnectError"))
    matcher = ScriptedJobMatcher(sends=[down], probes=[down] * 100)
    consumer, _, _ = consumer_for(matcher, max_hold_s=60)
    await consumer.forward(POSTING)
    assert isinstance(await consumer.forward(POSTING), GiveBack)


async def test_crash_is_retried() -> None:
    consumer, retry, _ = consumer_for(ExplodingMatcher())
    message = FakeIncomingMessage(POSTING)

    await handled(consumer, message)

    assert retry.sent[0][1].headers["x-error"] == "RuntimeError: bug"
    assert message.settled == "ack"


async def test_event_stays_queued_when_redelivery_fails() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryFailed(503, "indexing failed"))])
    timer = FakeTimer()
    forward = ForwardToMatcher(
        matcher,
        CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S),
        RateLimiter(1000, timer),
        timer,
        1,
        900,
    )
    redeliverer = Redeliverer(BrokenExchange(), BrokenExchange(), QUEUE, RETRY_DELAYS_S)
    consumer = RepeaterConsumer(forward, redeliverer, "/ingest/postings")
    message = FakeIncomingMessage(POSTING)

    await handled(consumer, message)

    assert message.settled == "nack requeue=True"


JOBSCZ = make_source(SourceKind.JOBSCZ, "lekar-brno", SourceSettings(source_key="jobs.cz"))
DISCOVERED = job_discovered(
    JOBSCZ, Posting("7", "https://x/7", "Nurse", "Clinic", "Brno", "<p>x</p>"), NOW
)
REF = PostingRef(SourceKind.JOBSCZ, "jobs.cz", "7")


def forgetting_consumer(
    matcher: ScriptedJobMatcher, store: InMemoryFingerprintStore
) -> tuple[RepeaterConsumer, CapturingExchange, CapturingExchange]:
    timer = FakeTimer()
    forward = ForwardToMatcher(
        matcher,
        CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S),
        RateLimiter(1000, timer),
        timer,
        1,
        900,
    )
    retry, default = CapturingExchange(), CapturingExchange()
    consumer = RepeaterConsumer(
        forward,
        Redeliverer(retry, default, QUEUE, RETRY_DELAYS_S),
        "/ingest/postings",
        ForgetUndeliveredPosting(store),
    )
    return consumer, retry, default


def discovered(attempt: int = 0) -> FakeIncomingMessage:
    encoded = encode_body(DISCOVERED.body)
    message = FakeIncomingMessage(encoded.body, encoded.encoding)
    message.headers = {"x-attempt": attempt}
    return message


async def test_dead_lettered_posting_is_forgotten_so_the_next_crawl_sends_it_again() -> None:
    store = InMemoryFingerprintStore(
        by_source={1: {"7": "a"}}, sources_by_key={(SourceKind.JOBSCZ, "jobs.cz"): (1,)}
    )
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryRejected(422, "title missing"))])
    consumer, _, default = forgetting_consumer(matcher, store)
    message = discovered()

    await handled(consumer, message)

    assert [key for key, _ in default.sent] == ["repeater.job.discovered.dlq"]
    assert store.undelivered == [REF]
    assert store.by_source == {1: {}}
    assert message.settled == "ack"


async def test_posting_whose_retries_run_out_is_forgotten() -> None:
    store = InMemoryFingerprintStore()
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryFailed(500, "bug"))])
    consumer, retry, default = forgetting_consumer(matcher, store)

    await handled(consumer, discovered(attempt=3))

    assert retry.sent == []
    assert [key for key, _ in default.sent] == ["repeater.job.discovered.dlq"]
    assert store.undelivered == [REF]


async def test_retried_or_handed_back_posting_is_not_forgotten() -> None:
    store = InMemoryFingerprintStore()
    down = Err(DeliveryFailed(503, "database down"))
    consumer, retry, default = forgetting_consumer(ScriptedJobMatcher(sends=[down] * 10), store)

    await handled(consumer, discovered())
    await handled(consumer, discovered())

    assert [key for key, _ in retry.sent] == ["repeater.job.discovered.1"]
    assert [key for key, _ in default.sent] == [QUEUE]
    assert store.undelivered == []


async def test_undecodable_dead_letter_forgets_nothing_and_says_so(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = InMemoryFingerprintStore()
    consumer, _, default = forgetting_consumer(ScriptedJobMatcher(), store)

    await handled(consumer, FakeIncomingMessage(b"not gzip", "gzip"))

    assert [key for key, _ in default.sent] == ["repeater.job.discovered.dlq"]
    assert store.undelivered == []
    assert "dead-lettered event names no posting to forget" in caplog.text


async def test_posting_that_cannot_be_forgotten_stays_dead_lettered_and_is_logged(
    caplog: pytest.LogCaptureFixture,
) -> None:
    store = InMemoryFingerprintStore(fail_forget_with=StorageFailed("db down"))
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryRejected(422, "title missing"))])
    consumer, _, default = forgetting_consumer(matcher, store)
    message = discovered()

    await handled(consumer, message)

    assert [key for key, _ in default.sent] == ["repeater.job.discovered.dlq"]
    assert message.settled == "ack"
    assert "is dead-lettered but still remembered" in caplog.text


async def test_crash_while_forgetting_does_not_requeue_the_dead_letter(
    caplog: pytest.LogCaptureFixture,
) -> None:
    class ExplodingStore(InMemoryFingerprintStore):
        async def forget_undelivered(self, posting: PostingRef) -> Result[None, StorageFailed]:
            raise RuntimeError("bug")

    matcher = ScriptedJobMatcher(sends=[Err(DeliveryRejected(422, "title missing"))])
    consumer, _, default = forgetting_consumer(matcher, ExplodingStore())
    message = discovered()

    await handled(consumer, message)

    assert [key for key, _ in default.sent] == ["repeater.job.discovered.dlq"]
    assert message.settled == "ack"
    assert "crashed" in caplog.text


async def test_consumer_without_forget_only_dead_letters() -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryRejected(422, "bad listing"))])
    consumer, _, dead_letter = consumer_for(matcher)

    await handled(consumer, discovered())

    assert [key for key, _ in dead_letter.sent] == ["repeater.job.discovered.dlq"]


class RecordingQueue:
    def __init__(self, name: str, log: list[str]) -> None:
        self.name = name
        self.log = log

    async def consume(self, callback: object) -> str:
        self.log.append(f"consume {self.name}")
        return "tag"


class RecordingChannel:
    def __init__(self, number: int, log: list[str]) -> None:
        self.number = number
        self.log = log

    async def set_qos(self, prefetch_count: int, global_: bool = False) -> None:
        self.log.append(f"channel {self.number}: prefetch {prefetch_count} global={global_}")

    async def get_queue(self, name: str) -> RecordingQueue:
        return RecordingQueue(f"{name} on channel {self.number}", self.log)


class RecordingConnection:
    def __init__(self) -> None:
        self.log: list[str] = []
        self.opened = 0

    async def channel(self) -> RecordingChannel:
        self.opened += 1
        return RecordingChannel(self.opened, self.log)


async def test_each_repeater_queue_is_consumed_on_a_channel_of_its_own() -> None:
    """Quorum queues refuse a global prefetch; a prefetch per consumer on a shared channel
    made one queue's stuck delivery close the other's channel too."""
    connection = RecordingConnection()

    async def handle(message: AbstractIncomingMessage) -> None:
        return None

    for queue in ("repeater.job.discovered", "repeater.source.crawled"):
        await consume_on_own_channel(
            cast(AbstractRobustConnection, connection),
            queue,
            2,
            handle,
            Consumers(CANCEL_TIMEOUT_S),
        )

    assert connection.log == [
        "channel 1: prefetch 2 global=False",
        "consume repeater.job.discovered on channel 1",
        "channel 2: prefetch 2 global=False",
        "consume repeater.source.crawled on channel 2",
    ]


async def test_event_that_breaks_the_contract_is_dead_lettered_without_being_sent() -> None:
    """The repeater sends with the ingest token; whoever may publish to `jobs` must not be
    able to make it send anything else."""
    matcher = ScriptedJobMatcher()
    consumer, _, dead_letter = consumer_for(matcher)
    message = FakeIncomingMessage(b'{"external_id": "7", "title": "Nurse"}')

    await handled(consumer, message)

    assert matcher.sent == []
    [(routing_key, dead)] = dead_letter.sent
    assert routing_key == "repeater.job.discovered.dlq"
    error = dead.headers["x-error"]
    assert isinstance(error, str)
    assert error.startswith("breaks the contract: missing: company")
    assert message.settled == "ack"
