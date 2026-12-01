import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta

import aio_pika
import httpx
import pytest
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage
from aiormq.exceptions import ChannelAccessRefused
from yarl import URL

from job_ingestor.domain.events import CrawlCompleted, CrawlRequested
from job_ingestor.domain.posting import Posting
from job_ingestor.domain.source import CrawlSchedule, Source, SourceKind, SourceSettings
from job_ingestor.infrastructure.rabbitmq.messages import (
    CRAWL_REQUESTED_QUEUE,
    REPEATER_LISTINGS_QUEUE,
    REPEATER_POSTINGS_QUEUE,
    dead_letter_queue,
    retry_queue,
)
from job_ingestor.infrastructure.rabbitmq.permissions import ingestor_permissions
from job_ingestor.infrastructure.rabbitmq.publisher import AmqpEventPublisher
from job_ingestor.infrastructure.rabbitmq.redelivery import (
    DeadLetter,
    FailedDelivery,
    Redeliverer,
    Retry,
)
from job_ingestor.infrastructure.rabbitmq.topology import Exchanges, declare_topology
from tests.defaults import DELIVERY_LIMIT, RETRY_DELAYS_S

NOW = datetime(2026, 11, 25, 12, tzinfo=UTC)
SOURCE = Source(
    id=1,
    kind=SourceKind.GREENHOUSE,
    slug="acme",
    settings=SourceSettings(),
    crawl_interval=timedelta(hours=6),
    enabled=True,
    schedule=CrawlSchedule(NOW),
)


@pytest.fixture
async def ingestor_url(broker_url: str, broker_api_url: str) -> AsyncIterator[str]:
    """A user holding exactly the permissions deploy/README.md tells operators to grant."""
    api_url = URL(broker_api_url)
    user, password = f"ingestor-it-{uuid.uuid4().hex[:8]}", uuid.uuid4().hex
    permissions = ingestor_permissions()
    async with httpx.AsyncClient(
        base_url=str(api_url.with_user(None)), auth=(api_url.user or "", api_url.password or "")
    ) as api:
        await management_ready(api)
        created = await api.put(f"/api/users/{user}", json={"password": password, "tags": ""})
        created.raise_for_status()
        granted = await api.put(
            f"/api/permissions/%2F/{user}",
            json={
                "configure": permissions.configure,
                "write": permissions.write,
                "read": permissions.read,
            },
        )
        granted.raise_for_status()
        yield str(URL(broker_url).with_user(user).with_password(password))
        await api.delete(f"/api/users/{user}")


async def management_ready(api: httpx.AsyncClient) -> None:
    for _ in range(30):
        try:
            if (await api.get("/api/overview")).status_code == 200:
                return
        except httpx.TransportError:
            pass
        await asyncio.sleep(1)
    raise AssertionError("the RabbitMQ management API did not answer")


async def received(channel: AbstractChannel, queue_name: str) -> AbstractIncomingMessage:
    queue = await channel.get_queue(queue_name)
    for _ in range(50):
        message = await queue.get(no_ack=False, fail=False)
        if message is not None:
            return message
        await asyncio.sleep(0.1)
    raise AssertionError(f"nothing arrived in {queue_name}")


async def test_ingestor_user_can_do_all_its_work(exchanges: Exchanges, ingestor_url: str) -> None:
    connection = await aio_pika.connect(ingestor_url)
    async with connection:
        channel = await connection.channel(publisher_confirms=True)
        own = await declare_topology(channel, DELIVERY_LIMIT, RETRY_DELAYS_S)
        publisher = AmqpEventPublisher(own)
        posting = Posting("7", "https://acme.com/7", "Nurse", "acme", "Brno", "<p>care</p>")

        assert await publisher.publish_crawl_requested(CrawlRequested(1, 1, NOW))
        assert await publisher.publish_postings(SOURCE, (posting,), NOW)
        listing = CrawlCompleted(SourceKind.GREENHOUSE, "acme", "acme", ("7",), True, NOW)
        assert await publisher.publish_crawl_completed(listing)
        await (await received(channel, CRAWL_REQUESTED_QUEUE)).ack()
        await (await received(channel, REPEATER_LISTINGS_QUEUE)).ack()

        event = await received(channel, REPEATER_POSTINGS_QUEUE)
        retry = await channel.get_exchange("repeater.retry")
        redeliverer = Redeliverer(
            retry, channel.default_exchange, REPEATER_POSTINGS_QUEUE, RETRY_DELAYS_S
        )
        assert await redeliverer.hand_back(FailedDelivery.of(event))
        await event.ack()
        handed_back = await received(channel, REPEATER_POSTINGS_QUEUE)
        assert await redeliverer.redeliver(FailedDelivery.of(handed_back), Retry("JobMatcher 503"))
        assert await redeliverer.redeliver(
            FailedDelivery.of(handed_back), DeadLetter("JobMatcher 422")
        )
        await handed_back.ack()
        await (await received(channel, dead_letter_queue(REPEATER_POSTINGS_QUEUE))).ack()
        await (await channel.get_queue(retry_queue(REPEATER_POSTINGS_QUEUE, 1))).purge()


async def test_ingestor_user_cannot_declare_a_queue_of_its_own(
    exchanges: Exchanges, ingestor_url: str
) -> None:
    """With a queue of its own bound to `jobs` it could read JobMatcher's events."""
    connection = await aio_pika.connect(ingestor_url)
    async with connection:
        channel = await connection.channel()
        with pytest.raises(ChannelAccessRefused):
            await channel.declare_queue(f"repeater.spy.{uuid.uuid4().hex[:8]}", auto_delete=True)


async def test_ingestor_user_cannot_read_a_queue_of_jobmatcher(
    channel: AbstractChannel, exchanges: Exchanges, ingestor_url: str
) -> None:
    # Durable: RabbitMQ 4 refuses transient non-exclusive queues (`transient_nonexcl_queues`).
    foreign = await channel.declare_queue(f"jobmatcher.it.{uuid.uuid4().hex[:8]}", durable=True)
    await channel.default_exchange.publish(aio_pika.Message(b"{}"), routing_key=foreign.name)
    connection = await aio_pika.connect(ingestor_url)
    try:
        async with connection:
            limited = await connection.channel()
            queue = await limited.get_queue(foreign.name, ensure=False)
            with pytest.raises(ChannelAccessRefused):
                await queue.get(fail=False)
    finally:
        await foreign.delete(if_unused=False, if_empty=False)
