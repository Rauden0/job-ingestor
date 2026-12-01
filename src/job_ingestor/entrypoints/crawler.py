from aio_pika.abc import AbstractChannel, AbstractIncomingMessage
from dishka import AsyncContainer

from job_ingestor.application.crawling import CrawlSource, CrawlSourceError
from job_ingestor.domain.errors import (
    CrawlSuperseded,
    PublishFailed,
    SourceDisabled,
    StorageFailed,
)
from job_ingestor.entrypoints.heartbeat import heartbeat
from job_ingestor.entrypoints.shutdown import Consumers, stop_on_sigterm
from job_ingestor.infrastructure.rabbitmq.compression import decode_body
from job_ingestor.infrastructure.rabbitmq.messages import (
    CRAWL_REQUESTED_QUEUE,
    parse_crawl_requested,
)
from job_ingestor.infrastructure.rabbitmq.redelivery import (
    DeadLetter,
    FailedDelivery,
    Redeliverer,
    Redeliverers,
    Redelivery,
    Retry,
)
from job_ingestor.infrastructure.rabbitmq.topology import Exchanges
from job_ingestor.infrastructure.settings import Settings
from job_ingestor.log import get_logger

log = get_logger(__name__)


class CrawlConsumer:
    def __init__(self, crawl_source: CrawlSource, redeliverer: Redeliverer) -> None:
        self._crawl_source = crawl_source
        self._redeliverer = redeliverer

    async def handle(self, message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=True, ignore_processed=True):
            redelivery = await self._run(message)
            if redelivery is None:
                return
            redelivered = await self._redeliverer.redeliver(FailedDelivery.of(message), redelivery)
            if not redelivered:
                log.error("crawl request kept in its queue: %s", redelivered.error.reason)
                await message.nack(requeue=True)

    async def _run(self, message: AbstractIncomingMessage) -> Redelivery | None:
        try:
            return await self.crawl(message.body, message.content_encoding)
        except Exception as exc:  # entry point: a crash must not lose the request
            log.exception("crawl request crashed")
            return Retry(f"{type(exc).__name__}: {exc}")

    async def crawl(self, body: bytes, encoding: str | None = None) -> Redelivery | None:
        request = decode_body(body, encoding).and_then(parse_crawl_requested)
        if not request:
            log.error("malformed crawl request: %s", request.error.reason)
            return DeadLetter(f"malformed crawl request: {request.error.reason}")
        report = await self._crawl_source.execute(request.value)
        if not report:
            return _after_failure(request.value.source_id, report.error)
        log.info(
            "source %d: listed %d, published %d, complete=%s",
            report.value.source_id,
            report.value.listed,
            report.value.published,
            report.value.complete,
        )
        return None


def _after_failure(source_id: int, error: CrawlSourceError) -> Redelivery | None:
    """Our database or broker failing is worth retrying soon. A source failing (down, rate
    limited, changed format) is already rescheduled with back-off by the crawl itself."""
    if isinstance(error, StorageFailed | PublishFailed):
        log.warning("crawl of source %d hit an infrastructure error: %s", source_id, error.message)
        return Retry(f"source {source_id}: {error.message}")
    if isinstance(error, SourceDisabled):
        log.info("skipped a crawl request of source %d: it is disabled", source_id)
        return None
    if isinstance(error, CrawlSuperseded):
        log.info(
            "skipped a crawl request of source %d: lease %d is no longer out",
            source_id,
            error.lease_token,
        )
        return None
    log.warning("crawl of source %d failed: %s", source_id, error.message)
    return None


async def run_crawler(container: AsyncContainer) -> None:
    with stop_on_sigterm() as stop:
        settings = await container.get(Settings)
        await container.get(Exchanges)
        channel = await container.get(AbstractChannel)
        await channel.set_qos(prefetch_count=settings.crawler_prefetch)
        redeliverers = await container.get(Redeliverers)
        consumer = CrawlConsumer(await container.get(CrawlSource), redeliverers.crawl)
        consumers = Consumers(settings.cancel_timeout_s)
        await consumers.consume(await channel.get_queue(CRAWL_REQUESTED_QUEUE), consumer.handle)
        log.info("crawler started")
        async with heartbeat(lambda: not channel.is_closed, settings.heartbeat_interval_s):
            await stop.wait()
        log.info("crawler stopping")
        await consumers.stop(settings.shutdown_timeout_s)
