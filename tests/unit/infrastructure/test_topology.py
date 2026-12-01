from typing import Any, cast

from aio_pika.abc import AbstractChannel

from job_ingestor.infrastructure.rabbitmq.topology import WORK_QUEUES, declare_topology
from tests.defaults import DELIVERY_LIMIT, RETRY_DELAYS_S


class RecordedQueue:
    def __init__(self, name: str, arguments: dict[str, object], bindings: list[Any]) -> None:
        self.name = name
        self.arguments = arguments
        self._bindings = bindings

    async def bind(self, exchange: "RecordedExchange", routing_key: str) -> None:
        self._bindings.append((self.name, exchange.name, routing_key))


class RecordedExchange:
    def __init__(self, name: str) -> None:
        self.name = name

    async def publish(self, message: object, routing_key: str) -> object:
        return None


class RecordingChannel:
    def __init__(self) -> None:
        self.exchanges: list[str] = []
        self.queues: dict[str, dict[str, object]] = {}
        self.bindings: list[tuple[str, str, str]] = []

    async def declare_exchange(self, name: str, *args: object, **kwargs: object) -> Any:
        self.exchanges.append(name)
        return RecordedExchange(name)

    async def declare_queue(
        self, name: str, durable: bool = False, arguments: dict[str, object] | None = None
    ) -> Any:
        self.queues[name] = arguments or {}
        return RecordedQueue(name, arguments or {}, self.bindings)


async def declared() -> RecordingChannel:
    channel = RecordingChannel()
    await declare_topology(cast(AbstractChannel, channel), DELIVERY_LIMIT, RETRY_DELAYS_S)
    return channel


async def test_retry_queue_returns_only_to_its_own_queue() -> None:
    channel = await declared()

    retry = channel.queues["ingestor.crawl.requested.retry.2"]

    assert retry["x-message-ttl"] == 300_000
    assert retry["x-dead-letter-exchange"] == ""
    assert retry["x-dead-letter-routing-key"] == "ingestor.crawl.requested"
    assert (
        "ingestor.crawl.requested.retry.2",
        "ingestor.retry",
        "ingestor.crawl.requested.2",
    ) in channel.bindings


async def test_crawl_requests_have_a_dead_letter_queue() -> None:
    channel = await declared()
    assert "ingestor.crawl.requested.dlq" in channel.queues
    work = channel.queues["ingestor.crawl.requested"]
    assert work["x-queue-type"] == "quorum"
    assert work["x-dead-letter-routing-key"] == "ingestor.crawl.requested.dlq"


async def test_repeater_queues_receive_crawl_events() -> None:
    channel = await declared()

    assert ("repeater.job.discovered", "jobs", "job.discovered") in channel.bindings
    assert ("repeater.source.crawled", "jobs", "source.crawled") in channel.bindings
    assert channel.queues["repeater.job.discovered"]["x-queue-type"] == "quorum"


async def test_repeater_queues_have_their_own_retry_chain() -> None:
    channel = await declared()

    retry = channel.queues["repeater.source.crawled.retry.1"]

    assert retry["x-dead-letter-routing-key"] == "repeater.source.crawled"
    assert (
        "repeater.source.crawled.retry.1",
        "repeater.retry",
        "repeater.source.crawled.1",
    ) in channel.bindings
    assert "repeater.job.discovered.dlq" in channel.queues


async def test_every_work_queue_has_a_delivery_limit() -> None:
    channel = await declared()

    for queue in WORK_QUEUES:
        assert channel.queues[queue]["x-delivery-limit"] == 20


async def test_a_queue_that_exists_without_the_limit_is_declared_as_it_is() -> None:
    channel = RecordingChannel()

    await declare_topology(
        cast(AbstractChannel, channel),
        DELIVERY_LIMIT,
        RETRY_DELAYS_S,
        frozenset({"repeater.job.discovered"}),
    )

    assert "x-delivery-limit" not in channel.queues["repeater.job.discovered"]
    assert channel.queues["repeater.source.crawled"]["x-delivery-limit"] == 20
    assert channel.queues["ingestor.crawl.requested"]["x-delivery-limit"] == 20
