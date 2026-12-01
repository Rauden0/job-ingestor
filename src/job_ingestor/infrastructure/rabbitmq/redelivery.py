from dataclasses import dataclass
from datetime import UTC, datetime

import aio_pika
from aio_pika.abc import AbstractIncomingMessage, HeadersType

from job_ingestor.domain.errors import PublishFailed
from job_ingestor.domain.result import Result, attempt
from job_ingestor.infrastructure.rabbitmq.errors import PUBLISH_ERRORS, publish_failed
from job_ingestor.infrastructure.rabbitmq.messages import (
    dead_letter_queue,
    retry_key,
)
from job_ingestor.infrastructure.rabbitmq.topology import Exchange
from job_ingestor.log import get_logger

ATTEMPT_HEADER = "x-attempt"
ERROR_HEADER = "x-error"
FAILED_AT_HEADER = "x-failed-at"

log = get_logger(__name__)


@dataclass(frozen=True, slots=True)
class Retry:
    reason: str


@dataclass(frozen=True, slots=True)
class DeadLetter:
    reason: str


type Redelivery = Retry | DeadLetter


@dataclass(frozen=True, slots=True)
class FailedDelivery:
    body: bytes
    encoding: str | None
    headers: HeadersType
    message_id: str | None = None

    @classmethod
    def of(cls, message: AbstractIncomingMessage) -> "FailedDelivery":
        headers = dict(message.headers or {})
        return cls(message.body, message.content_encoding, headers, message.message_id)

    @property
    def attempt(self) -> int:
        value = self.headers.get(ATTEMPT_HEADER, 0)
        return value if isinstance(value, int) else 0


class Redeliverer:
    """Sends a failed message of `queue` to its next delay queue, or to its dead-letter queue
    when the retries are used up or the message can never succeed."""

    def __init__(
        self,
        retry: Exchange,
        dead_letter: Exchange,
        queue: str,
        delays_s: tuple[int, ...],
    ) -> None:
        self._retry = retry
        self._dead_letter = dead_letter
        self._queue = queue
        self._delays_s = delays_s

    def dead_letters(self, delivery: FailedDelivery, outcome: Redelivery) -> bool:
        """Whether `redeliver` sends this delivery to the dead-letter queue."""
        return isinstance(outcome, DeadLetter) or delivery.attempt + 1 > len(self._delays_s)

    async def redeliver(
        self, delivery: FailedDelivery, outcome: Redelivery
    ) -> Result[None, PublishFailed]:
        attempt_no = delivery.attempt + 1
        message = _message(delivery, attempt_no, outcome.reason)
        if not self.dead_letters(delivery, outcome):
            return await self._retry_later(message, attempt_no, outcome.reason)
        sent = await _publish(self._dead_letter, message, dead_letter_queue(self._queue))
        if sent:
            log.error(
                "%s: dead-lettered after %d attempts: %s", self._queue, attempt_no, outcome.reason
            )
        return sent

    async def hand_back(self, delivery: FailedDelivery) -> Result[None, PublishFailed]:
        """Puts the message unchanged at the back of its own queue, so the caller can ack it.
        A nack with requeue counts as a delivery, and quorum queues dead-letter a message after
        20 of those, which would turn a long JobMatcher outage into dead letters."""
        message = aio_pika.Message(
            delivery.body,
            content_type="application/json",
            content_encoding=delivery.encoding,
            delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            message_id=delivery.message_id,
            headers=dict(delivery.headers),
        )
        return await _publish(self._dead_letter, message, self._queue)

    async def _retry_later(
        self, message: aio_pika.Message, attempt_no: int, reason: str
    ) -> Result[None, PublishFailed]:
        sent = await _publish(self._retry, message, retry_key(self._queue, attempt_no))
        if sent:
            log.warning(
                "%s: retry %d of %d in %ds: %s",
                self._queue,
                attempt_no,
                len(self._delays_s),
                self._delays_s[attempt_no - 1],
                reason,
            )
        return sent


async def _publish(
    exchange: Exchange, message: aio_pika.Message, routing_key: str
) -> Result[None, PublishFailed]:
    async def run() -> None:
        await exchange.publish(message, routing_key=routing_key)

    return await attempt(run, publish_failed, PUBLISH_ERRORS)


@dataclass(frozen=True, slots=True)
class Redeliverers:
    crawl: Redeliverer
    postings: Redeliverer
    listings: Redeliverer


def _message(delivery: FailedDelivery, attempt: int, reason: str) -> aio_pika.Message:
    return aio_pika.Message(
        delivery.body,
        content_type="application/json",
        content_encoding=delivery.encoding,
        delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
        message_id=delivery.message_id,
        headers={
            ATTEMPT_HEADER: attempt,
            ERROR_HEADER: reason[:500],
            FAILED_AT_HEADER: datetime.now(UTC).isoformat(),
        },
    )
