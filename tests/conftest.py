from collections.abc import AsyncIterator, Iterator
from pathlib import Path

import aio_pika
import pytest
from aio_pika.abc import AbstractChannel, AbstractRobustConnection
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from job_ingestor.infrastructure.rabbitmq.messages import (
    CRAWL_REQUESTED_QUEUE,
    REPEATER_LISTINGS_QUEUE,
    REPEATER_POSTINGS_QUEUE,
    dead_letter_queue,
    retry_queue,
)
from job_ingestor.infrastructure.rabbitmq.topology import Exchanges, declare_topology
from tests.defaults import DELIVERY_LIMIT, RETRY_DELAYS_S
from tests.infrastructure import Broker, broker, create_database, migrate, postgres_url

LEVEL_MARKERS = {"integration": pytest.mark.integration, "e2e": pytest.mark.e2e}
WORK_QUEUES = (CRAWL_REQUESTED_QUEUE, REPEATER_POSTINGS_QUEUE, REPEATER_LISTINGS_QUEUE)
TEST_DATABASE = "ingestor_test"


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    for item in items:
        level = item.path.relative_to(Path(__file__).parent).parts[0]
        if level in LEVEL_MARKERS:
            item.add_marker(LEVEL_MARKERS[level])


@pytest.fixture(scope="session")
def postgres_server() -> Iterator[str]:
    with postgres_url() as url:
        yield url


@pytest.fixture(scope="session")
def database_url(postgres_server: str) -> str:
    url = create_database(postgres_server, TEST_DATABASE)
    migrate(url)
    return url


@pytest.fixture
async def engine(database_url: str) -> AsyncIterator[AsyncEngine]:
    engine = create_async_engine(database_url)
    async with engine.begin() as connection:
        await connection.execute(
            text("TRUNCATE source, posting_fingerprint, host_slot RESTART IDENTITY")
        )
    yield engine
    await engine.dispose()


@pytest.fixture(scope="session")
def rabbitmq() -> Iterator[Broker]:
    with broker() as running:
        yield running


@pytest.fixture(scope="session")
def broker_url(rabbitmq: Broker) -> str:
    return rabbitmq.amqp_url


@pytest.fixture(scope="session")
def broker_api_url(rabbitmq: Broker) -> str:
    if rabbitmq.api_url is None:
        pytest.skip("TEST_AMQP_URL is set without TEST_RABBITMQ_API_URL")
    return rabbitmq.api_url


@pytest.fixture
async def amqp_connection(broker_url: str) -> AsyncIterator[AbstractRobustConnection]:
    connection = await aio_pika.connect_robust(broker_url)
    yield connection
    await connection.close()


@pytest.fixture
async def channel(amqp_connection: AbstractRobustConnection) -> AbstractChannel:
    return await amqp_connection.channel(publisher_confirms=True)


@pytest.fixture
async def exchanges(channel: AbstractChannel) -> Exchanges:
    declared = await declare_topology(channel, DELIVERY_LIMIT, RETRY_DELAYS_S)
    for name in all_topology_queues():
        queue = await channel.get_queue(name)
        await queue.purge()
    return declared


def all_topology_queues() -> tuple[str, ...]:
    return tuple(
        name
        for queue in WORK_QUEUES
        for name in (
            queue,
            dead_letter_queue(queue),
            *(retry_queue(queue, attempt) for attempt in range(1, len(RETRY_DELAYS_S) + 1)),
        )
    )
