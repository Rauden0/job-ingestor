from dataclasses import dataclass
from typing import Protocol

import aio_pika
from aio_pika.abc import AbstractChannel, AbstractConnection, AbstractQueue
from aio_pika.exceptions import ChannelPreconditionFailed

from job_ingestor.infrastructure.rabbitmq.messages import (
    CRAWL_REQUESTED,
    CRAWL_REQUESTED_QUEUE,
    INGESTOR_EXCHANGE,
    INGESTOR_RETRY_EXCHANGE,
    JOB_DISCOVERED,
    JOBS_EXCHANGE,
    REPEATER_LISTINGS_QUEUE,
    REPEATER_POSTINGS_QUEUE,
    REPEATER_RETRY_EXCHANGE,
    SOURCE_CRAWLED,
    dead_letter_queue,
    retry_key,
    retry_queue,
)
from job_ingestor.log import get_logger

DEFAULT_EXCHANGE = ""
REPEATER_BINDINGS = (
    (REPEATER_POSTINGS_QUEUE, JOB_DISCOVERED),
    (REPEATER_LISTINGS_QUEUE, SOURCE_CRAWLED),
)
WORK_QUEUES = (CRAWL_REQUESTED_QUEUE, *(queue for queue, _ in REPEATER_BINDINGS))

log = get_logger(__name__)


class Exchange(Protocol):
    async def publish(self, message: aio_pika.Message, routing_key: str) -> object: ...


@dataclass(frozen=True, slots=True)
class Exchanges:
    jobs: Exchange
    ingestor: Exchange


async def declare_topology(
    channel: AbstractChannel,
    delivery_limit: int,
    retry_delays_s: tuple[int, ...],
    without_limit: frozenset[str] = frozenset(),
) -> Exchanges:
    """`without_limit` names the work queues that exist without a delivery limit, see
    `queues_without_delivery_limit`."""
    jobs = await channel.declare_exchange(JOBS_EXCHANGE, aio_pika.ExchangeType.TOPIC, durable=True)
    ingestor = await channel.declare_exchange(
        INGESTOR_EXCHANGE, aio_pika.ExchangeType.DIRECT, durable=True
    )
    crawl = await declare_work_queue(
        channel, CRAWL_REQUESTED_QUEUE, _limit(delivery_limit, CRAWL_REQUESTED_QUEUE, without_limit)
    )
    await crawl.bind(ingestor, routing_key=CRAWL_REQUESTED)
    await declare_retry_chain(
        channel, INGESTOR_RETRY_EXCHANGE, CRAWL_REQUESTED_QUEUE, retry_delays_s
    )
    for queue, routing_key in REPEATER_BINDINGS:
        repeated = await declare_work_queue(
            channel, queue, _limit(delivery_limit, queue, without_limit)
        )
        await repeated.bind(jobs, routing_key=routing_key)
        await declare_retry_chain(channel, REPEATER_RETRY_EXCHANGE, queue, retry_delays_s)
    return Exchanges(jobs, ingestor)


def _limit(delivery_limit: int, queue: str, without_limit: frozenset[str]) -> int | None:
    return None if queue in without_limit else delivery_limit


async def declare_work_queue(
    channel: AbstractChannel, queue: str, delivery_limit: int | None
) -> AbstractQueue:
    """A quorum queue dead-letters a message redelivered more often than `delivery_limit`
    instead of dropping it. The limit is set on the queue, since RabbitMQ 3.13 has no limit of
    its own (RabbitMQ 4 defaults to 20); None declares the queue without one."""
    arguments: dict[str, str | int] = {
        "x-queue-type": "quorum",
        "x-dead-letter-exchange": DEFAULT_EXCHANGE,
        "x-dead-letter-routing-key": dead_letter_queue(queue),
    }
    if delivery_limit is not None:
        arguments["x-delivery-limit"] = delivery_limit
    declared: AbstractQueue = await channel.declare_queue(
        queue, durable=True, arguments=dict(arguments)
    )
    return declared


async def queues_without_delivery_limit(
    connection: AbstractConnection, delivery_limit: int, queues: tuple[str, ...] = WORK_QUEUES
) -> frozenset[str]:
    """The work queues that exist without `x-delivery-limit`. The broker refuses to declare an
    existing queue with other arguments, so these must be declared as they are; a policy can
    limit them (deploy/README.md). Declares the missing ones, each on a channel of its own
    because a refusal closes it. `connection` must not be a robust one, which would reopen
    the refused channel."""
    found: set[str] = set()
    for queue in queues:
        channel = await connection.channel()
        try:
            await declare_work_queue(channel, queue, delivery_limit)
        except ChannelPreconditionFailed:
            log.warning(
                "queue %s exists without x-delivery-limit and is kept as it is: set the "
                "delivery-limit policy of deploy/README.md",
                queue,
            )
            found.add(queue)
        else:
            await channel.close()
    return frozenset(found)


async def declare_retry_chain(
    channel: AbstractChannel,
    exchange: str,
    queue: str,
    delays_s: tuple[int, ...],
) -> None:
    retry = await channel.declare_exchange(exchange, aio_pika.ExchangeType.DIRECT, durable=True)
    for attempt, delay_s in enumerate(delays_s, start=1):
        delayed = await channel.declare_queue(
            retry_queue(queue, attempt),
            durable=True,
            arguments={
                "x-message-ttl": delay_s * 1000,
                "x-dead-letter-exchange": DEFAULT_EXCHANGE,
                "x-dead-letter-routing-key": queue,
            },
        )
        await delayed.bind(retry, routing_key=retry_key(queue, attempt))
    await channel.declare_queue(dead_letter_queue(queue), durable=True)
