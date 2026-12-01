import asyncio
import json
import uuid
from collections.abc import AsyncIterator, Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import aio_pika
import pytest
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractRobustConnection
from aio_pika.exceptions import ChannelPreconditionFailed

from job_ingestor.application.forwarding import CircuitBreaker, ForwardToMatcher, RateLimiter
from job_ingestor.application.undelivered import ForgetUndeliveredPosting
from job_ingestor.domain.errors import DeliveryRejected, DeliveryUnauthorized
from job_ingestor.domain.events import CrawlCompleted, CrawlRequested
from job_ingestor.domain.posting import Posting, PostingRef
from job_ingestor.domain.result import Err
from job_ingestor.domain.source import CrawlSchedule, Source, SourceKind, SourceSettings
from job_ingestor.entrypoints.dead_letters import list_dead_letters, replay_dead_letters
from job_ingestor.entrypoints.repeater import RepeaterConsumer, consume_on_own_channel
from job_ingestor.entrypoints.shutdown import Consumers
from job_ingestor.infrastructure.container import build_container
from job_ingestor.infrastructure.rabbitmq.compression import decode_body
from job_ingestor.infrastructure.rabbitmq.messages import (
    CRAWL_REQUESTED_QUEUE,
    REPEATER_LISTINGS_QUEUE,
    REPEATER_POSTINGS_QUEUE,
    dead_letter_queue,
    job_discovered,
    parse_crawl_requested,
)
from job_ingestor.infrastructure.rabbitmq.publisher import AmqpEventPublisher, amqp_message
from job_ingestor.infrastructure.rabbitmq.redelivery import (
    DeadLetter,
    FailedDelivery,
    Redeliverer,
    Retry,
)
from job_ingestor.infrastructure.rabbitmq.topology import (
    Exchanges,
    declare_retry_chain,
    declare_topology,
    declare_work_queue,
    queues_without_delivery_limit,
)
from job_ingestor.infrastructure.settings import Settings
from tests.conftest import WORK_QUEUES
from tests.defaults import (
    BREAKER_FIRST_PAUSE_S,
    BREAKER_MAX_PAUSE_S,
    CANCEL_TIMEOUT_S,
    DELIVERY_LIMIT,
    RETRY_DELAYS_S,
)
from tests.unit.fakes import FakeTimer, InMemoryFingerprintStore, ScriptedJobMatcher

NOW = datetime(2026, 11, 25, 12, tzinfo=UTC)
REPEATER_QUEUES = (REPEATER_POSTINGS_QUEUE, REPEATER_LISTINGS_QUEUE)
SOURCE = Source(
    id=1,
    kind=SourceKind.GREENHOUSE,
    slug="acme",
    settings=SourceSettings(),
    crawl_interval=timedelta(hours=6),
    enabled=True,
    schedule=CrawlSchedule(NOW),
)


async def receive(
    channel: AbstractChannel, queue_name: str, wait_s: float = 5.0
) -> AbstractIncomingMessage:
    queue = await channel.get_queue(queue_name)
    deadline = asyncio.get_running_loop().time() + wait_s
    while asyncio.get_running_loop().time() < deadline:
        message = await queue.get(no_ack=False, fail=False)
        if message is not None:
            return message
        await asyncio.sleep(0.1)
    raise AssertionError(f"nothing arrived in {queue_name} within {wait_s}s")


async def waiting(channel: AbstractChannel, queue_name: str) -> int:
    underlay = await channel.get_underlay_channel()
    declared = await underlay.queue_declare(queue_name, passive=True)
    return int(declared.message_count or 0)


@dataclass(frozen=True, slots=True)
class Chain:
    queue: str
    redeliverer: Redeliverer


@pytest.fixture
async def chain(channel: AbstractChannel) -> AsyncIterator[Chain]:
    queue = f"it.{uuid.uuid4().hex[:8]}"
    exchange = f"{queue}.retry"
    await declare_work_queue(channel, queue, DELIVERY_LIMIT)
    await declare_retry_chain(channel, exchange, queue, delays_s=(1,))
    retry = await channel.get_exchange(exchange)
    yield Chain(queue, Redeliverer(retry, channel.default_exchange, queue, delays_s=(1,)))
    for name in (queue, f"{queue}.retry.1", dead_letter_queue(queue)):
        await channel.queue_delete(name)
    await channel.exchange_delete(exchange)


async def test_a_queue_declared_without_the_delivery_limit_is_found_and_kept(
    broker_url: str, channel: AbstractChannel
) -> None:
    old, new = f"it.{uuid.uuid4().hex[:8]}", f"it.{uuid.uuid4().hex[:8]}"
    await declare_work_queue(channel, old, None)

    async with await aio_pika.connect(broker_url) as probe:
        assert await queues_without_delivery_limit(probe, DELIVERY_LIMIT, (old, new)) == {old}
        # the second look finds the queue the first one declared with the limit
        assert await queues_without_delivery_limit(probe, DELIVERY_LIMIT, (old, new)) == {old}

    await declare_work_queue(channel, old, None)
    await declare_work_queue(channel, new, DELIVERY_LIMIT)
    for name in (old, new):
        await channel.queue_delete(name)


async def test_topology_can_be_declared_again(
    channel: AbstractChannel, exchanges: Exchanges
) -> None:
    await declare_topology(channel, DELIVERY_LIMIT, RETRY_DELAYS_S)
    for queue in WORK_QUEUES:
        assert await waiting(channel, queue) == 0


async def test_work_queues_are_quorum_queues(
    amqp_connection: AbstractRobustConnection, exchanges: Exchanges
) -> None:
    other = await amqp_connection.channel()
    with pytest.raises(ChannelPreconditionFailed):
        await other.declare_queue(CRAWL_REQUESTED_QUEUE, durable=True)


async def test_both_repeater_queues_are_consumed_on_channels_of_their_own(
    amqp_connection: AbstractRobustConnection, exchanges: Exchanges
) -> None:
    """Quorum queues refuse a consumer on a channel with global QoS; per-queue channels with
    a per-consumer prefetch are accepted."""
    received: dict[str, asyncio.Event] = {q: asyncio.Event() for q in REPEATER_QUEUES}

    def handler(queue: str) -> Callable[[AbstractIncomingMessage], Awaitable[None]]:
        async def handle(message: AbstractIncomingMessage) -> None:
            await message.ack()
            received[queue].set()

        return handle

    for queue in REPEATER_QUEUES:
        await consume_on_own_channel(
            amqp_connection, queue, 1, handler(queue), Consumers(CANCEL_TIMEOUT_S)
        )
    publisher = AmqpEventPublisher(exchanges)
    posting = Posting("7", "https://acme.com/7", "Nurse", "acme", "Brno", "<p>care</p>")
    assert await publisher.publish_postings(SOURCE, (posting,), NOW)
    event = CrawlCompleted(SourceKind.GREENHOUSE, "acme", "acme", ("7",), True, NOW)
    assert await publisher.publish_crawl_completed(event)

    await asyncio.wait_for(asyncio.gather(*(e.wait() for e in received.values())), 10)


async def test_posting_reaches_the_repeater_queue_gzipped(
    channel: AbstractChannel, exchanges: Exchanges
) -> None:
    posting = Posting("7", "https://acme.com/7", "Nurse", "acme", "Brno", "<p>care</p>" * 200)

    assert await AmqpEventPublisher(exchanges).publish_postings(SOURCE, (posting,), NOW)

    message = await receive(channel, REPEATER_POSTINGS_QUEUE)
    await message.ack()
    assert message.content_encoding == "gzip"
    assert message.headers["x-attempt"] == 0
    body = json.loads(decode_body(message.body, message.content_encoding).unwrap())
    assert message.message_id == body["event_id"]
    assert body["external_id"] == "7"
    assert body["kind"] == "greenhouse"
    assert body["company"] == "acme"


async def test_completed_crawl_reaches_the_listing_queue(
    channel: AbstractChannel, exchanges: Exchanges
) -> None:
    event = CrawlCompleted(
        SourceKind.LEVER, "acme", "acme", ("1", "2"), complete=True, crawled_at=NOW
    )

    assert await AmqpEventPublisher(exchanges).publish_crawl_completed(event)

    message = await receive(channel, REPEATER_LISTINGS_QUEUE)
    await message.ack()
    body = json.loads(message.body)
    assert body.pop("event_id") == message.message_id
    assert body == {
        "schema_version": 1,
        "crawled_at": NOW.isoformat(),
        "kind": "lever",
        "source": "acme",
        "scope": "acme",
        "external_ids": ["1", "2"],
        "complete": True,
    }


async def test_crawl_request_reaches_only_the_crawl_queue(
    channel: AbstractChannel, exchanges: Exchanges
) -> None:
    request = CrawlRequested(5, lease_token=3, requested_at=NOW)
    assert await AmqpEventPublisher(exchanges).publish_crawl_requested(request)

    message = await receive(channel, CRAWL_REQUESTED_QUEUE)
    await message.ack()
    assert parse_crawl_requested(message.body).unwrap() == request
    assert await waiting(channel, REPEATER_POSTINGS_QUEUE) == 0


async def test_retried_message_returns_to_its_queue_after_the_delay(
    channel: AbstractChannel, chain: Chain
) -> None:
    delivery = FailedDelivery(b'{"source_id": 1}', None, {"x-attempt": 0})

    assert await chain.redeliverer.redeliver(delivery, Retry("db down"))

    assert await waiting(channel, chain.queue) == 0
    returned = await receive(channel, chain.queue, wait_s=10)
    await returned.ack()
    assert returned.headers["x-attempt"] == 1
    assert returned.headers["x-error"] == "db down"
    assert returned.body == b'{"source_id": 1}'


async def test_retries_used_up_end_in_the_dead_letter_queue(
    channel: AbstractChannel, chain: Chain
) -> None:
    delivery = FailedDelivery(b"{}", None, {"x-attempt": 1})

    assert await chain.redeliverer.redeliver(delivery, Retry("still down"))

    dead = await receive(channel, dead_letter_queue(chain.queue))
    await dead.ack()
    assert dead.headers["x-attempt"] == 2
    assert await waiting(channel, f"{chain.queue}.retry.1") == 0


async def test_dead_letter_outcome_skips_the_retries(
    channel: AbstractChannel, chain: Chain
) -> None:
    assert await chain.redeliverer.redeliver(FailedDelivery(b"x", None, {}), DeadLetter("bad"))
    dead = await receive(channel, dead_letter_queue(chain.queue))
    await dead.ack()
    assert dead.headers["x-error"] == "bad"


async def test_handing_back_more_often_than_the_delivery_limit_keeps_the_message(
    channel: AbstractChannel, chain: Chain
) -> None:
    await channel.default_exchange.publish(
        aio_pika.Message(b"held", message_id="e-1", headers={"x-attempt": 1}),
        routing_key=chain.queue,
    )

    for _ in range(25):
        message = await receive(channel, chain.queue)
        assert await chain.redeliverer.hand_back(FailedDelivery.of(message))
        await message.ack()

    held = await receive(channel, chain.queue)
    await held.ack()
    assert (held.body, held.message_id, held.headers["x-attempt"]) == (b"held", "e-1", 1)
    assert await waiting(channel, dead_letter_queue(chain.queue)) == 0


async def test_refused_token_hands_the_event_back_without_using_an_attempt(
    channel: AbstractChannel, chain: Chain
) -> None:
    refused = Err(DeliveryUnauthorized(401, "invalid ingest token"))
    matcher = ScriptedJobMatcher(sends=[refused], probes=[refused] * 100)
    timer = FakeTimer()
    forward = ForwardToMatcher(
        matcher,
        CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S),
        RateLimiter(1000, timer),
        timer,
        1,
        60,
    )
    consumer = RepeaterConsumer(forward, chain.redeliverer, "/ingest/postings")
    posting = Posting("7", "https://acme.com/7", "Dev", "Acme", "Brno", "<p/>")
    body = job_discovered(SOURCE, posting, NOW).body
    await channel.default_exchange.publish(
        aio_pika.Message(body, message_id="e-7", headers={"x-attempt": 1}),
        routing_key=chain.queue,
    )

    await consumer.handle(await receive(channel, chain.queue))

    held = await receive(channel, chain.queue)
    await held.ack()
    assert (held.body, held.message_id, held.headers["x-attempt"]) == (body, "e-7", 1)
    assert await waiting(channel, f"{chain.queue}.retry.1") == 0
    assert await waiting(channel, dead_letter_queue(chain.queue)) == 0


async def test_dead_lettered_posting_is_forgotten(channel: AbstractChannel, chain: Chain) -> None:
    matcher = ScriptedJobMatcher(sends=[Err(DeliveryRejected(422, "title missing"))])
    timer = FakeTimer()
    forward = ForwardToMatcher(
        matcher,
        CircuitBreaker(matcher, timer, BREAKER_FIRST_PAUSE_S, BREAKER_MAX_PAUSE_S),
        RateLimiter(1000, timer),
        timer,
        1,
        60,
    )
    store = InMemoryFingerprintStore()
    consumer = RepeaterConsumer(
        forward, chain.redeliverer, "/ingest/postings", ForgetUndeliveredPosting(store)
    )
    posting = Posting("7", "https://acme.com/7", "Dev", "Acme", "Brno", "<p/>")
    await channel.default_exchange.publish(
        amqp_message(job_discovered(SOURCE, posting, NOW)), routing_key=chain.queue
    )

    await consumer.handle(await receive(channel, chain.queue))

    dead = await receive(channel, dead_letter_queue(chain.queue))
    await dead.ack()
    assert dead.headers["x-error"] == "JobMatcher 422: title missing"
    assert store.undelivered == [PostingRef(SourceKind.GREENHOUSE, "acme", "7")]


async def test_rejected_message_is_dead_lettered_by_the_broker(
    channel: AbstractChannel, chain: Chain
) -> None:
    await channel.default_exchange.publish(aio_pika.Message(b"poison"), routing_key=chain.queue)

    message = await receive(channel, chain.queue)
    await message.reject(requeue=False)

    dead = await receive(channel, dead_letter_queue(chain.queue))
    await dead.ack()
    assert dead.body == b"poison"


async def test_dead_letter_cli_lists_then_replays(
    channel: AbstractChannel,
    exchanges: Exchanges,
    broker_url: str,
    capsys: pytest.CaptureFixture[str],
) -> None:
    failed = aio_pika.Message(
        b'{"source_id": 9}',
        headers={"x-attempt": 3, "x-error": "db down", "x-failed-at": NOW.isoformat()},
    )
    await channel.default_exchange.publish(
        failed, routing_key=dead_letter_queue(CRAWL_REQUESTED_QUEUE)
    )
    settings = Settings.model_validate({"amqp_url": broker_url})
    container = build_container(settings)

    try:
        assert await list_dead_letters(container, "crawl", 10) == 0
        listed = capsys.readouterr().out
        await asyncio.sleep(0.2)
        still_dead = await waiting(channel, dead_letter_queue(CRAWL_REQUESTED_QUEUE))
        assert await replay_dead_letters(container, "crawl", 10) == 0
    finally:
        await container.close()

    assert "attempt 3  db down" in listed
    assert still_dead == 1
    replayed = await receive(channel, CRAWL_REQUESTED_QUEUE)
    await replayed.ack()
    assert replayed.headers["x-attempt"] == 0
    assert replayed.body == b'{"source_id": 9}'
    assert await waiting(channel, dead_letter_queue(CRAWL_REQUESTED_QUEUE)) == 0
