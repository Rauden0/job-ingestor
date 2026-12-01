import asyncio
import signal
from pathlib import Path
from typing import cast

import pytest
from aio_pika.abc import AbstractChannel, AbstractIncomingMessage, AbstractQueue
from dishka import AsyncContainer

from job_ingestor.application.crawling import PlanCrawls
from job_ingestor.entrypoints import heartbeat
from job_ingestor.entrypoints.planner import run_planner
from job_ingestor.entrypoints.shutdown import Consumers, Handler, stop_on_sigterm
from job_ingestor.infrastructure.settings import Settings
from tests.defaults import CANCEL_TIMEOUT_S
from tests.unit.fakes import (
    FakeIncomingMessage,
    FixedClock,
    InMemorySourceRepository,
    RecordingPublisher,
)


class FakeQueue:
    name = "q"

    def __init__(self) -> None:
        self.handler: Handler | None = None
        self.cancelled: list[str] = []

    async def consume(self, handler: Handler) -> str:
        self.handler = handler
        return "tag-1"

    async def cancel(self, tag: str, timeout: float | None = None) -> None:  # noqa: ASYNC109
        self.cancelled.append(tag)

    def deliver(self) -> "asyncio.Task[None]":
        assert self.handler is not None
        message = cast(AbstractIncomingMessage, FakeIncomingMessage(b""))
        handle = self.handler

        async def run() -> None:
            await handle(message)

        return asyncio.create_task(run())


async def test_sigterm_sets_the_stop_event_and_restores_the_handler() -> None:
    before = signal.getsignal(signal.SIGTERM)

    with stop_on_sigterm() as stop:
        signal.raise_signal(signal.SIGTERM)
        async with asyncio.timeout(1):
            await stop.wait()

    assert signal.getsignal(signal.SIGTERM) == before


async def test_stopping_cancels_the_consumer_and_waits_for_the_delivery_in_flight() -> None:
    queue, consumers, done = FakeQueue(), Consumers(CANCEL_TIMEOUT_S), asyncio.Event()
    release = asyncio.Event()

    async def handle(message: AbstractIncomingMessage) -> None:
        await release.wait()
        done.set()

    await consumers.consume(cast(AbstractQueue, queue), handle)
    queue.deliver()
    await asyncio.sleep(0)
    stopping = asyncio.create_task(consumers.stop(5))
    await asyncio.sleep(0.01)

    assert queue.cancelled == ["tag-1"]
    assert not stopping.done()

    release.set()
    await stopping
    assert done.is_set()


async def test_stopping_cancels_a_delivery_that_does_not_finish_in_time() -> None:
    queue, consumers = FakeQueue(), Consumers(CANCEL_TIMEOUT_S)

    async def handle(message: AbstractIncomingMessage) -> None:
        await asyncio.Event().wait()

    await consumers.consume(cast(AbstractQueue, queue), handle)
    delivery = queue.deliver()
    await asyncio.sleep(0)

    await consumers.stop(0.01)

    assert delivery.cancelled()


class OpenChannel:
    is_closed = False


class PlannerContainer:
    def __init__(self) -> None:
        self.publisher = RecordingPublisher()
        self._provided: dict[type, object] = {
            Settings: Settings(planner_interval_s=3600),
            PlanCrawls: PlanCrawls(InMemorySourceRepository(), self.publisher, FixedClock()),
            AbstractChannel: OpenChannel(),
        }

    async def get(self, kind: type) -> object:
        return self._provided[kind]


async def test_the_planner_returns_on_sigterm_without_sleeping_out_its_interval(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    beats = tmp_path / "heartbeat"
    monkeypatch.setattr(heartbeat, "HEARTBEAT_FILE", beats)
    running = asyncio.create_task(run_planner(cast(AsyncContainer, PlannerContainer())))
    await asyncio.sleep(0.01)

    assert beats.exists()
    signal.raise_signal(signal.SIGTERM)

    async with asyncio.timeout(1):
        await running


@pytest.mark.parametrize("alive", [True, False])
async def test_the_heartbeat_file_is_touched_only_while_alive(tmp_path: Path, alive: bool) -> None:
    path = tmp_path / "heartbeat"
    beating = asyncio.create_task(heartbeat.beat(path, lambda: alive, 0.001))
    await asyncio.sleep(0.01)
    beating.cancel()

    assert path.exists() == alive


def test_the_deploy_health_checks_read_the_heartbeat_file() -> None:
    compose = Path(__file__).parents[3] / "deploy" / "docker-compose.yml"

    assert f"'/tmp/{heartbeat.HEARTBEAT_FILE.name}'" in compose.read_text(encoding="utf-8")
