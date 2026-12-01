from aio_pika.abc import HeadersType

from job_ingestor.domain.errors import PublishFailed
from job_ingestor.domain.result import Err, Ok
from job_ingestor.infrastructure.rabbitmq.redelivery import (
    DeadLetter,
    FailedDelivery,
    Redeliverer,
    Retry,
)
from tests.unit.fakes import BrokenExchange, CapturingExchange

QUEUE = "repeater.job.discovered"


def setup(queue: str = QUEUE) -> tuple[Redeliverer, CapturingExchange, CapturingExchange]:
    retry, dead_letter = CapturingExchange(), CapturingExchange()
    return Redeliverer(retry, dead_letter, queue, delays_s=(30, 300)), retry, dead_letter


def delivery(attempt: int | None = None) -> FailedDelivery:
    headers: HeadersType = {} if attempt is None else {"x-attempt": attempt}
    return FailedDelivery(b'{"source_id": 1}', "gzip", headers)


async def test_first_failure_goes_to_the_queues_first_delay_queue() -> None:
    redeliverer, retry, dead_letter = setup()

    assert await redeliverer.redeliver(delivery(), Retry("db down")) == Ok(None)

    [(routing_key, message)] = retry.sent
    assert routing_key == "repeater.job.discovered.1"
    assert message.headers["x-attempt"] == 1
    assert message.headers["x-error"] == "db down"
    assert message.content_encoding == "gzip"
    assert message.body == b'{"source_id": 1}'
    assert dead_letter.sent == []


async def test_later_failure_waits_longer() -> None:
    redeliverer, retry, _ = setup()
    await redeliverer.redeliver(delivery(attempt=1), Retry("db down"))
    assert retry.sent[0][0] == "repeater.job.discovered.2"


async def test_each_queue_routes_to_its_own_chain() -> None:
    redeliverer, retry, dead_letter = setup("ingestor.crawl.requested")

    await redeliverer.redeliver(delivery(), Retry("db down"))
    await redeliverer.redeliver(delivery(), DeadLetter("malformed"))

    assert retry.sent[0][0] == "ingestor.crawl.requested.1"
    assert dead_letter.sent[0][0] == "ingestor.crawl.requested.dlq"


async def test_retries_used_up_goes_to_dead_letter_queue() -> None:
    redeliverer, retry, dead_letter = setup()

    await redeliverer.redeliver(delivery(attempt=2), Retry("db still down"))

    assert retry.sent == []
    [(routing_key, message)] = dead_letter.sent
    assert routing_key == "repeater.job.discovered.dlq"
    assert message.headers["x-attempt"] == 3
    assert "x-failed-at" in message.headers


async def test_dead_letter_skips_retries() -> None:
    redeliverer, retry, dead_letter = setup()
    await redeliverer.redeliver(delivery(), DeadLetter("malformed"))
    assert retry.sent == []
    assert dead_letter.sent[0][1].headers["x-error"] == "malformed"


def test_attempt_defaults_to_zero_for_unknown_headers() -> None:
    assert FailedDelivery(b"", None, {"x-attempt": "two"}).attempt == 0


async def test_broker_failure_is_returned_as_publish_failed() -> None:
    redeliverer = Redeliverer(BrokenExchange(), BrokenExchange(), QUEUE, (30, 300))

    retried = await redeliverer.redeliver(delivery(), Retry("db down"))
    dead = await redeliverer.redeliver(delivery(), DeadLetter("malformed"))

    assert isinstance(retried, Err) and isinstance(retried.error, PublishFailed)
    assert isinstance(dead, Err) and "broker gone" in dead.error.reason


async def test_retry_keeps_the_message_id() -> None:
    redeliverer, retry, _ = setup()
    failed = FailedDelivery(b"{}", None, {}, message_id="4711")

    await redeliverer.redeliver(failed, Retry("JobMatcher 503"))

    [(_, message)] = retry.sent
    assert message.message_id == "4711"


def test_dead_letters_tells_which_deliveries_end_in_the_dead_letter_queue() -> None:
    redeliverer, _, _ = setup()
    assert not redeliverer.dead_letters(delivery(attempt=1), Retry("down"))
    assert redeliverer.dead_letters(delivery(attempt=2), Retry("down"))
    assert redeliverer.dead_letters(delivery(), DeadLetter("bad"))
