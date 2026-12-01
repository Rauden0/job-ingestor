from dataclasses import dataclass

from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractRobustConnection
from dishka import AsyncContainer

from job_ingestor.application.forwarding import ForwardError, ForwardToMatcher
from job_ingestor.application.undelivered import ForgetUndeliveredPosting
from job_ingestor.domain.errors import DeliveryRejected, ForwardingPaused
from job_ingestor.domain.result import Err
from job_ingestor.entrypoints.heartbeat import heartbeat
from job_ingestor.entrypoints.shutdown import Consumers, Handler, stop_on_sigterm
from job_ingestor.infrastructure.jobmatcher import LISTINGS_PATH, POSTINGS_PATH
from job_ingestor.infrastructure.rabbitmq.compression import decode_body
from job_ingestor.infrastructure.rabbitmq.contracts import (
    JOB_DISCOVERED_CONTRACT,
    SOURCE_CRAWLED_CONTRACT,
)
from job_ingestor.infrastructure.rabbitmq.messages import (
    REPEATER_LISTINGS_QUEUE,
    REPEATER_POSTINGS_QUEUE,
    parse_job_discovered,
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


@dataclass(frozen=True, slots=True)
class GiveBack:
    reason: str


type Outcome = Redelivery | GiveBack | None

# The repeater sends with JobMatcher's ingest token whatever reaches its queues, and anyone
# who may publish to the shared `jobs` exchange can put a body there.
CONTRACTS = {POSTINGS_PATH: JOB_DISCOVERED_CONTRACT, LISTINGS_PATH: SOURCE_CRAWLED_CONTRACT}


class RepeaterConsumer:
    def __init__(
        self,
        forward: ForwardToMatcher,
        redeliverer: Redeliverer,
        path: str,
        forget: ForgetUndeliveredPosting | None = None,
    ) -> None:
        """`forget`, for postings: what to do with a posting that is dead-lettered."""
        self._forward = forward
        self._redeliverer = redeliverer
        self._path = path
        self._contract = CONTRACTS[path]
        self._forget = forget

    async def handle(self, message: AbstractIncomingMessage) -> None:
        async with message.process(requeue=True, ignore_processed=True):
            outcome = await self._run(message)
            if outcome is None:
                return
            delivery = FailedDelivery.of(message)
            if isinstance(outcome, GiveBack):
                log.warning("%s: %s, handing the event back", self._path, outcome.reason)
                redelivered = await self._redeliverer.hand_back(delivery)
            else:
                redelivered = await self._redeliverer.redeliver(delivery, outcome)
                if redelivered and self._redeliverer.dead_letters(delivery, outcome):
                    await self._forget_dead_letter(delivery)
            if not redelivered:
                log.error("%s: event kept in its queue: %s", self._path, redelivered.error.reason)
                await message.nack(requeue=True)

    async def _forget_dead_letter(self, delivery: FailedDelivery) -> None:
        """JobMatcher never got this posting: forget its fingerprint so the next crawl sends
        it again instead of leaving it only in the dead-letter queue."""
        if self._forget is None:
            return
        decoded = decode_body(delivery.body, delivery.encoding)
        posting = parse_job_discovered(decoded.value) if decoded else Err(decoded.error)
        if not posting:
            log.error(
                "%s: dead-lettered event names no posting to forget: %s", self._path, posting.error
            )
            return
        try:
            forgotten = await self._forget.execute(posting.value)
        except Exception:  # entry point: the event is dead-lettered already, never requeue it
            log.exception("%s: forgetting %s crashed", self._path, posting.value)
            return
        if not forgotten:
            log.error(
                "%s: %s is dead-lettered but still remembered, so no crawl sends it again "
                "until it changes: %s",
                self._path,
                posting.value,
                forgotten.error.reason,
            )

    async def _run(self, message: AbstractIncomingMessage) -> Outcome:
        try:
            return await self.forward(message.body, message.content_encoding)
        except Exception as exc:  # entry point: a crash must not lose the event
            log.exception("forwarding to %s crashed", self._path)
            return Retry(f"{type(exc).__name__}: {exc}")

    async def forward(self, body: bytes, encoding: str | None = None) -> Outcome:
        decoded = decode_body(body, encoding)
        if not decoded:
            log.error("undecodable event for %s: %s", self._path, decoded.error.reason)
            return DeadLetter(f"undecodable body: {decoded.error.reason}")
        conforming = self._contract.check(decoded.value)
        if not conforming:
            log.error("event for %s breaks the contract: %s", self._path, conforming.error.reason)
            return DeadLetter(f"breaks the contract: {conforming.error.reason}")
        sent = await self._forward.execute(self._path, conforming.value)
        if not sent:
            return _after_failure(sent.error)
        log.debug("forwarded event to %s", self._path)
        return None


def _after_failure(error: ForwardError) -> Outcome:
    if isinstance(error, ForwardingPaused):
        return GiveBack(f"JobMatcher still unavailable after {error.waited_s:.0f}s")
    if isinstance(error, DeliveryRejected):
        return DeadLetter(f"JobMatcher {error.status}: {error.reason}")
    status = error.status or "unreachable"
    return Retry(f"JobMatcher {status}: {error.reason}")


async def consume_on_own_channel(
    connection: AbstractRobustConnection,
    queue_name: str,
    prefetch: int,
    handle: Handler,
    consumers: Consumers,
) -> AbstractChannel:
    """Quorum queues refuse a channel-wide (global) prefetch, so each queue gets a channel and
    a prefetch of its own; ForwardToMatcher counts the wait for a free slot against each
    event's hold. A channel closed for one queue's stuck delivery leaves the other's work be."""
    channel = await connection.channel()
    await channel.set_qos(prefetch_count=prefetch)
    queue = await channel.get_queue(queue_name)
    await consumers.consume(queue, handle)
    return channel


async def run_repeater(container: AsyncContainer) -> None:
    with stop_on_sigterm() as stop:
        settings = await container.get(Settings)
        await container.get(Exchanges)
        connection = await container.get(AbstractRobustConnection)
        forward = await container.get(ForwardToMatcher)
        redeliverers = await container.get(Redeliverers)
        forget = await container.get(ForgetUndeliveredPosting)
        handlers = (
            (
                REPEATER_POSTINGS_QUEUE,
                RepeaterConsumer(forward, redeliverers.postings, POSTINGS_PATH, forget),
            ),
            (
                REPEATER_LISTINGS_QUEUE,
                RepeaterConsumer(forward, redeliverers.listings, LISTINGS_PATH),
            ),
        )
        consumers = Consumers(settings.cancel_timeout_s)
        channels = [
            await consume_on_own_channel(
                connection, queue_name, settings.repeater_concurrency, consumer.handle, consumers
            )
            for queue_name, consumer in handlers
        ]
        log.info(
            "repeater started: forwarding to %s, concurrency %d, %.1f requests/s",
            settings.jobmatcher_url,
            settings.repeater_concurrency,
            settings.repeater_rate_per_s,
        )
        async with heartbeat(
            lambda: not any(c.is_closed for c in channels), settings.heartbeat_interval_s
        ):
            await stop.wait()
        log.info("repeater stopping")
        await consumers.stop(settings.shutdown_timeout_s)
