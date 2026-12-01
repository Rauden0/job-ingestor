import aio_pika
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractQueue
from dishka import AsyncContainer

from job_ingestor.infrastructure.rabbitmq.compression import decode_body
from job_ingestor.infrastructure.rabbitmq.messages import (
    CRAWL_REQUESTED_QUEUE,
    REPEATER_LISTINGS_QUEUE,
    REPEATER_POSTINGS_QUEUE,
    dead_letter_queue,
)
from job_ingestor.infrastructure.rabbitmq.redelivery import (
    ATTEMPT_HEADER,
    ERROR_HEADER,
    FAILED_AT_HEADER,
)
from job_ingestor.infrastructure.rabbitmq.topology import Exchanges
from job_ingestor.log import get_logger

DEAD_LETTER_SOURCES = {
    "crawl": CRAWL_REQUESTED_QUEUE,
    "postings": REPEATER_POSTINGS_QUEUE,
    "listings": REPEATER_LISTINGS_QUEUE,
}

log = get_logger(__name__)


async def list_dead_letters(container: AsyncContainer, source: str, limit: int) -> int:
    queue = await _dead_letter_queue(container, source)
    held = await _take(queue, limit)
    for message in held:
        print(describe(message))
        await message.nack(requeue=True)
    print(f"{len(held)} message(s) shown from {queue.name}")
    return 0


async def replay_dead_letters(container: AsyncContainer, source: str, limit: int) -> int:
    queue = await _dead_letter_queue(container, source)
    channel = await container.get(AbstractChannel)
    target = DEAD_LETTER_SOURCES[source]
    replayed = 0
    for message in await _take(queue, limit):
        fresh = aio_pika.Message(
            message.body,
            content_type=message.content_type,
            content_encoding=message.content_encoding,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=message.message_id,
            headers={ATTEMPT_HEADER: 0},
        )
        await channel.default_exchange.publish(fresh, routing_key=target)
        await message.ack()
        replayed += 1
    log.info("replayed %d message(s) from %s to %s", replayed, queue.name, target)
    return 0


def describe(message: AbstractIncomingMessage) -> str:
    headers = message.headers or {}
    body = decode_body(message.body, message.content_encoding)
    preview = body.value[:200].decode(errors="replace") if body else f"<{body.error.reason}>"
    failed_at = _text(headers.get(FAILED_AT_HEADER), "?")
    attempt = _text(headers.get(ATTEMPT_HEADER), "?")
    error = _text(headers.get(ERROR_HEADER), "no error recorded")
    return f"{failed_at}  attempt {attempt}  {error}\n    {preview}"


def _text(value: object, default: str) -> str:
    if value is None:
        return default
    return value.decode(errors="replace") if isinstance(value, bytes) else str(value)


async def _dead_letter_queue(container: AsyncContainer, source: str) -> AbstractQueue:
    await container.get(Exchanges)
    channel = await container.get(AbstractChannel)
    queue: AbstractQueue = await channel.get_queue(dead_letter_queue(DEAD_LETTER_SOURCES[source]))
    return queue


async def _take(queue: AbstractQueue, limit: int) -> list[AbstractIncomingMessage]:
    taken: list[AbstractIncomingMessage] = []
    while len(taken) < limit:
        message = await queue.get(no_ack=False, fail=False)
        if message is None:
            break
        taken.append(message)
    return taken
