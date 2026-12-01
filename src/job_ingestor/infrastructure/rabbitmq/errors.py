import asyncio

from aio_pika.exceptions import AMQPError
from aiormq.exceptions import ChannelInvalidStateError

from job_ingestor.domain.errors import PublishFailed

# ChannelInvalidStateError, a publish on a channel that is closed or still reopening, is a
# RuntimeError rather than an AMQPError.
PUBLISH_ERRORS: tuple[type[Exception], ...] = (
    AMQPError,
    ChannelInvalidStateError,
    OSError,
    asyncio.TimeoutError,
)


def publish_failed(exc: Exception) -> PublishFailed:
    return PublishFailed(f"{type(exc).__name__}: {exc}"[:500])
