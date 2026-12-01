import asyncio
from datetime import UTC, datetime, timedelta

import aio_pika
from aio_pika.exceptions import AMQPConnectionError
from aiormq.exceptions import ChannelInvalidStateError

from job_ingestor.domain.posting import Posting
from job_ingestor.domain.result import Err, Ok
from job_ingestor.domain.source import CrawlSchedule, Source, SourceKind, SourceSettings
from job_ingestor.infrastructure.rabbitmq.publisher import PUBLISH_BATCH, AmqpEventPublisher
from job_ingestor.infrastructure.rabbitmq.topology import Exchange, Exchanges
from tests.unit.fakes import CapturingExchange

NOW = datetime(2026, 1, 1, tzinfo=UTC)
SOURCE = Source(
    1, SourceKind.LEVER, "acme", SourceSettings(), timedelta(hours=6), True, CrawlSchedule(NOW)
)


def postings(count: int) -> tuple[Posting, ...]:
    return tuple(
        Posting(str(i), f"https://x.cz/{i}", "Dev", "Acme", None, "") for i in range(count)
    )


class SlowExchange:
    def __init__(self, fail_at: int | None = None) -> None:
        self.in_flight = 0
        self.peak = 0
        self.started = 0
        self.fail_at = fail_at

    async def publish(self, message: aio_pika.Message, routing_key: str) -> object:
        number = self.started
        self.started += 1
        self.in_flight += 1
        self.peak = max(self.peak, self.in_flight)
        try:
            await asyncio.sleep(0)
            if number == self.fail_at:
                raise AMQPConnectionError("broker gone")
        finally:
            self.in_flight -= 1
        return None


def publisher(jobs: Exchange) -> AmqpEventPublisher:
    return AmqpEventPublisher(Exchanges(jobs=jobs, ingestor=CapturingExchange()))


async def test_postings_are_published_in_batches() -> None:
    jobs = SlowExchange()
    result = await publisher(jobs).publish_postings(SOURCE, postings(PUBLISH_BATCH * 3), NOW)
    assert result == Ok(None)
    assert jobs.started == PUBLISH_BATCH * 3
    assert jobs.peak == PUBLISH_BATCH


async def test_a_failed_publish_stops_later_batches_and_leaves_nothing_running() -> None:
    jobs = SlowExchange(fail_at=5)
    result = await publisher(jobs).publish_postings(SOURCE, postings(PUBLISH_BATCH * 3), NOW)
    assert isinstance(result, Err)
    assert "broker gone" in result.error.reason
    assert jobs.started == PUBLISH_BATCH
    assert jobs.in_flight == 0


class ClosedChannelExchange:
    async def publish(self, message: aio_pika.Message, routing_key: str) -> object:
        raise ChannelInvalidStateError("channel is closed")


async def test_a_publish_on_a_closed_channel_is_a_failed_publish() -> None:
    result = await publisher(ClosedChannelExchange()).publish_postings(SOURCE, postings(1), NOW)

    assert isinstance(result, Err)
    assert "channel is closed" in result.error.reason
