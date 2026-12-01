import asyncio
from contextlib import suppress

from aio_pika.abc import AbstractChannel
from dishka import AsyncContainer

from job_ingestor.application.crawling import PlanCrawls, PlanReport
from job_ingestor.entrypoints.heartbeat import heartbeat
from job_ingestor.entrypoints.shutdown import drain, stop_on_sigterm
from job_ingestor.infrastructure.settings import Settings
from job_ingestor.log import get_logger

log = get_logger(__name__)


async def plan_once(plan_crawls: PlanCrawls, batch_size: int) -> PlanReport | None:
    report = await plan_crawls.execute(batch_size)
    if not report:
        log.error("planning failed: %s", report.error.message)
        return None
    for failure in report.value.failed:
        log.error("crawl request not published: %s", failure.reason)
    if report.value.requested:
        log.info("requested %d crawls", report.value.requested)
    return report.value


async def plan_until(
    stop: asyncio.Event, plan_crawls: PlanCrawls, batch_size: int, interval_s: float
) -> None:
    while not stop.is_set():
        try:
            report = await plan_once(plan_crawls, batch_size)
        except Exception:  # entry point: one failed round must not stop the planning
            log.exception("planning crashed")
            report = None
        batch_was_full = report is not None and report.requested >= batch_size
        if not batch_was_full:
            with suppress(TimeoutError):
                async with asyncio.timeout(interval_s):
                    await stop.wait()


async def run_planner(container: AsyncContainer) -> None:
    with stop_on_sigterm() as stop:
        settings = await container.get(Settings)
        plan_crawls = await container.get(PlanCrawls)
        channel = await container.get(AbstractChannel)
        log.info("planner started")
        planning = asyncio.create_task(
            plan_until(stop, plan_crawls, settings.planner_batch_size, settings.planner_interval_s)
        )
        stopping = asyncio.create_task(stop.wait())
        async with heartbeat(lambda: not channel.is_closed, settings.heartbeat_interval_s):
            await asyncio.wait({planning, stopping}, return_when=asyncio.FIRST_COMPLETED)
        stopping.cancel()
        if stop.is_set():
            log.info("planner stopping")
            await drain({planning}, settings.shutdown_timeout_s, settings.cancel_timeout_s)
        if planning.done() and not planning.cancelled():
            planning.result()  # a crash of the loop is the worker's crash
