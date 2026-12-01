import asyncio
from datetime import datetime

import aio_pika

from job_ingestor.domain.errors import PublishFailed
from job_ingestor.domain.events import CrawlCompleted, CrawlRequested
from job_ingestor.domain.posting import Posting
from job_ingestor.domain.result import Err, Ok, Result
from job_ingestor.domain.source import Source
from job_ingestor.infrastructure.rabbitmq.compression import encode_body
from job_ingestor.infrastructure.rabbitmq.errors import PUBLISH_ERRORS, publish_failed
from job_ingestor.infrastructure.rabbitmq.messages import (
    OutgoingMessage,
    crawl_requested,
    job_discovered,
    source_crawled,
)
from job_ingestor.infrastructure.rabbitmq.topology import Exchange, Exchanges
from job_ingestor.log import get_logger

log = get_logger(__name__)

# Publishes awaiting their broker confirm at once; a crawl may list thousands of postings.
PUBLISH_BATCH = 100


def amqp_message(message: OutgoingMessage) -> aio_pika.Message:
    encoded = encode_body(message.body)
    return aio_pika.Message(
        encoded.body,
        content_type="application/json",
        content_encoding=encoded.encoding,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        headers={"x-attempt": 0},
        message_id=message.message_id,
    )


class AmqpEventPublisher:
    def __init__(self, exchanges: Exchanges) -> None:
        self._exchanges = exchanges

    async def publish_postings(
        self, source: Source, postings: tuple[Posting, ...], crawled_at: datetime
    ) -> Result[None, PublishFailed]:
        messages = [job_discovered(source, posting, crawled_at) for posting in postings]
        return await self._publish(self._exchanges.jobs, messages)

    async def publish_crawl_completed(self, event: CrawlCompleted) -> Result[None, PublishFailed]:
        return await self._publish(self._exchanges.jobs, [source_crawled(event)])

    async def publish_crawl_requested(self, event: CrawlRequested) -> Result[None, PublishFailed]:
        return await self._publish(self._exchanges.ingestor, [crawl_requested(event)])

    async def _publish(
        self, exchange: Exchange, messages: list[OutgoingMessage]
    ) -> Result[None, PublishFailed]:
        for start in range(0, len(messages), PUBLISH_BATCH):
            published = await _publish_batch(exchange, messages[start : start + PUBLISH_BATCH])
            if not published:
                return published
        log.debug("published %d messages", len(messages))
        return Ok(None)


async def _publish_batch(
    exchange: Exchange, messages: list[OutgoingMessage]
) -> Result[None, PublishFailed]:
    """Waits for every publish of the batch, so none keeps running after a failure."""
    outcomes = await asyncio.gather(
        *(exchange.publish(amqp_message(m), routing_key=m.routing_key) for m in messages),
        return_exceptions=True,
    )
    for outcome in outcomes:
        if isinstance(outcome, PUBLISH_ERRORS):
            return Err(publish_failed(outcome))
        if isinstance(outcome, BaseException):
            raise outcome
    return Ok(None)
