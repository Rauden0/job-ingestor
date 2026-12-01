import re
from dataclasses import dataclass

from job_ingestor.infrastructure.rabbitmq.messages import (
    CRAWL_REQUESTED_QUEUE,
    INGESTOR_EXCHANGE,
    INGESTOR_RETRY_EXCHANGE,
    JOBS_EXCHANGE,
    REPEATER_LISTINGS_QUEUE,
    REPEATER_POSTINGS_QUEUE,
    REPEATER_RETRY_EXCHANGE,
)

EXCHANGES = (JOBS_EXCHANGE, INGESTOR_EXCHANGE, INGESTOR_RETRY_EXCHANGE, REPEATER_RETRY_EXCHANGE)
WORK_QUEUES = (CRAWL_REQUESTED_QUEUE, REPEATER_POSTINGS_QUEUE, REPEATER_LISTINGS_QUEUE)
# A work queue's retry queues and its dead-letter queue (`retry_queue`, `dead_letter_queue`).
QUEUE_SUFFIXES = r"(\.retry\.[0-9]+|\.dlq)?"
# Publishing to the default exchange (redeliveries, hand-backs, dead letters) and declaring a
# queue whose dead-letter exchange is the default one need write access to it.
DEFAULT_EXCHANGE = "amq.default"


@dataclass(frozen=True, slots=True)
class Permissions:
    configure: str
    write: str
    read: str


def ingestor_permissions() -> Permissions:
    """What planner, crawler, repeater and the `dlq` command need on the shared broker: their
    own exchanges and queues by exact name, so they can neither touch JobMatcher's resources
    nor declare a queue of their own to read its events."""
    exchanges = "|".join(map(re.escape, EXCHANGES))
    queues = f"({'|'.join(map(re.escape, WORK_QUEUES))}){QUEUE_SUFFIXES}"
    own = f"^({exchanges}|{queues})$"
    write = f"^({re.escape(DEFAULT_EXCHANGE)}|{exchanges}|{queues})$"
    return Permissions(configure=own, write=write, read=own)


def set_permissions_command(user: str, vhost: str = "/") -> str:
    permissions = ingestor_permissions()
    return (
        f"rabbitmqctl set_permissions -p {vhost} {user} "
        f"'{permissions.configure}' '{permissions.write}' '{permissions.read}'"
    )
