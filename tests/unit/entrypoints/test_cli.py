from pathlib import Path

from dishka import make_async_container

from job_ingestor.entrypoints.cli import build_parser, run_seed, with_container
from job_ingestor.infrastructure.container import UseCaseProvider
from tests.unit.entrypoints.test_api import FakeProvider
from tests.unit.fakes import InMemorySourceRepository

SEED_FILE = Path(__file__).parents[3] / "sources.yaml"


def test_parser_reads_dead_letter_options() -> None:
    args = build_parser().parse_args(["dlq", "replay", "--queue", "postings", "--limit", "5"])
    assert (args.command, args.action, args.queue, args.limit) == ("dlq", "replay", "postings", 5)


def test_parser_defaults_api_to_all_interfaces() -> None:
    args = build_parser().parse_args(["api"])
    assert (args.host, args.port) == ("0.0.0.0", 8001)


async def test_run_seed_registers_the_shipped_seed_file() -> None:
    repository = InMemorySourceRepository()
    container = make_async_container(FakeProvider(repository), UseCaseProvider())

    code = await run_seed(container, SEED_FILE.read_text(encoding="utf-8"))

    await container.close()
    assert code == 0
    assert len(repository.sources) > 10


async def test_run_seed_rejects_an_invalid_file() -> None:
    container = make_async_container(FakeProvider(InMemorySourceRepository()), UseCaseProvider())
    assert await run_seed(container, "sources: {}") == 1
    await container.close()


async def test_with_container_turns_none_into_exit_code_zero() -> None:
    async def nothing(_: object) -> None:
        return None

    async def failure(_: object) -> int:
        return 3

    assert await with_container(nothing) == 0
    assert await with_container(failure) == 3
