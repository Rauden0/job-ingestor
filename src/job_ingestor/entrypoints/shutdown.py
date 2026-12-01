import asyncio
import signal
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from types import FrameType
from typing import Any

from aio_pika.abc import AbstractIncomingMessage, AbstractQueue

from job_ingestor.log import get_logger

log = get_logger(__name__)

type Handler = Callable[[AbstractIncomingMessage], Awaitable[None]]


@contextmanager
def stop_on_sigterm() -> Iterator[asyncio.Event]:
    """The event is set when the process receives SIGTERM, which otherwise kills it at once."""
    loop = asyncio.get_running_loop()
    stop = asyncio.Event()

    def request_stop(signum: int, frame: FrameType | None) -> None:
        loop.call_soon_threadsafe(stop.set)

    # signal.signal rather than loop.add_signal_handler, which Windows does not implement.
    previous = signal.signal(signal.SIGTERM, request_stop)
    try:
        yield stop
    finally:
        signal.signal(signal.SIGTERM, previous)


async def drain(tasks: set[asyncio.Task[Any]], timeout_s: float, cancel_timeout_s: float) -> None:
    """Waits for the tasks to finish and cancels those that do not in time, then gives them
    `cancel_timeout_s` to clean up: hand their message back, forget what they had not published."""
    if not tasks:
        return
    _, unfinished = await asyncio.wait(set(tasks), timeout=timeout_s)
    if not unfinished:
        return
    log.warning("cancelling %d tasks that did not finish within %.0fs", len(unfinished), timeout_s)
    for task in unfinished:
        task.cancel()
    await asyncio.wait(unfinished, timeout=cancel_timeout_s)


class Consumers:
    """A worker's consumers and the deliveries they are handling. On SIGTERM it cancels the
    consumers and waits for the work begun, and only then may the container close what that
    work uses."""

    def __init__(self, cancel_timeout_s: float) -> None:
        self._cancel_timeout_s = cancel_timeout_s
        self._started: list[tuple[AbstractQueue, str]] = []
        self._handling: set[asyncio.Task[Any]] = set()

    async def consume(self, queue: AbstractQueue, handle: Handler) -> None:
        async def tracked(message: AbstractIncomingMessage) -> None:
            task = asyncio.current_task()
            assert task is not None
            self._handling.add(task)
            try:
                await handle(message)
            finally:
                self._handling.discard(task)

        self._started.append((queue, await queue.consume(tracked)))

    async def stop(self, timeout_s: float) -> None:
        """Takes no further deliveries, then drains those being handled. A message whose
        handling is cancelled goes back to its queue."""
        for queue, tag in self._started:
            try:
                await queue.cancel(tag, timeout=self._cancel_timeout_s)
            except Exception:  # shutting down anyway: closing the channel cancels it too
                log.exception("could not cancel the consumer of %s", queue.name)
        self._started.clear()
        await drain(self._handling, timeout_s, self._cancel_timeout_s)
