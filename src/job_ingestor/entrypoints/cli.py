import argparse
import asyncio
import sys
from collections.abc import Awaitable, Callable
from pathlib import Path

import uvicorn
from alembic.config import Config
from dishka import AsyncContainer

from job_ingestor.application.sources import RegisterSource
from job_ingestor.entrypoints.crawler import run_crawler
from job_ingestor.entrypoints.dead_letters import (
    DEAD_LETTER_SOURCES,
    list_dead_letters,
    replay_dead_letters,
)
from job_ingestor.entrypoints.migrate import migrate
from job_ingestor.entrypoints.planner import run_planner
from job_ingestor.entrypoints.repeater import run_repeater
from job_ingestor.entrypoints.seed import parse_seed, seed
from job_ingestor.infrastructure.container import build_container
from job_ingestor.infrastructure.settings import Settings
from job_ingestor.log import get_logger, start_logging, stop_logging

log = get_logger("job_ingestor")


async def with_container(run: Callable[[AsyncContainer], Awaitable[int | None]]) -> int:
    container = build_container(Settings())
    try:
        return await run(container) or 0
    finally:
        await container.close()


async def run_seed(container: AsyncContainer, seed_text: str) -> int:
    drafts = parse_seed(seed_text)
    if not drafts:
        log.error("invalid seed file: %s", drafts.error.message)
        return 1
    report = await seed(await container.get(RegisterSource), drafts.value)
    for error in report.skipped:
        log.warning("skipped: %s", error.message)
    log.info("registered %d sources, skipped %d", len(report.registered), len(report.skipped))
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="job-ingestor")
    commands = parser.add_subparsers(dest="command", required=True)
    api = commands.add_parser("api")
    api.add_argument("--host", default="0.0.0.0")
    api.add_argument("--port", type=int, default=8001)
    commands.add_parser("planner")
    commands.add_parser("crawler")
    commands.add_parser("repeater", help="forward crawl events to JobMatcher over HTTP")
    seed_command = commands.add_parser("seed")
    seed_command.add_argument("path", type=Path)
    dlq = commands.add_parser("dlq", help="inspect or replay messages that kept failing")
    dlq.add_argument("action", choices=["list", "replay"])
    dlq.add_argument("--queue", choices=list(DEAD_LETTER_SOURCES), default="crawl")
    dlq.add_argument("--limit", type=int, default=100)
    commands.add_parser(
        "migrate", help="upgrade the database, unless a newer release has migrated it already"
    )
    return parser


def main() -> None:
    settings = Settings()
    start_logging(settings.log_level, settings.log_format)
    try:
        sys.exit(run_command(build_parser().parse_args(), settings))
    finally:
        stop_logging()


def run_command(args: argparse.Namespace, settings: Settings) -> int:
    match args.command:
        case "api":
            uvicorn.run(
                "job_ingestor.entrypoints.api:create_app",
                factory=True,
                host=args.host,
                port=args.port,
            )
            return 0
        case "planner":
            return asyncio.run(with_container(run_planner))
        case "crawler":
            return asyncio.run(with_container(run_crawler))
        case "repeater":
            return asyncio.run(with_container(run_repeater))
        case "seed":
            seed_text = args.path.read_text(encoding="utf-8")
            return asyncio.run(with_container(lambda c: run_seed(c, seed_text)))
        case "dlq":
            action = list_dead_letters if args.action == "list" else replay_dead_letters
            return asyncio.run(with_container(lambda c: action(c, args.queue, args.limit)))
        case "migrate":
            return migrate(Config("alembic.ini"), settings.database_url)
    raise AssertionError(args.command)
