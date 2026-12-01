import asyncio
import os
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path

from alembic.config import Config
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine
from testcontainers.community.postgres import PostgresContainer
from testcontainers.community.rabbitmq import RabbitMqContainer

from alembic import command

ROOT = Path(__file__).parents[1]
POSTGRES_IMAGE = "postgres:16"
RABBITMQ_IMAGE = "rabbitmq:4-management"
MANAGEMENT_PORT = 15672
TEST_LABEL = {"org.jobingestor.purpose": "tests"}


@contextmanager
def postgres_url() -> Iterator[str]:
    configured = os.environ.get("TEST_DATABASE_URL")
    if configured:
        yield configured
        return
    container = PostgresContainer(POSTGRES_IMAGE, driver="asyncpg")
    container.with_kwargs(labels=TEST_LABEL)
    with container:
        yield container.get_connection_url()


@dataclass(frozen=True, slots=True)
class Broker:
    amqp_url: str
    # the management HTTP API, with an administrator's credentials in the URL
    api_url: str | None


@contextmanager
def broker() -> Iterator[Broker]:
    configured = os.environ.get("TEST_AMQP_URL")
    if configured:
        yield Broker(configured, os.environ.get("TEST_RABBITMQ_API_URL"))
        return
    container = RabbitMqContainer(RABBITMQ_IMAGE)
    container.with_exposed_ports(MANAGEMENT_PORT)
    container.with_kwargs(labels=TEST_LABEL)
    with container:
        host = container.get_container_host_ip()
        port = container.get_exposed_port(container.port)
        api_port = container.get_exposed_port(MANAGEMENT_PORT)
        credentials = f"{container.username}:{container.password}"
        yield Broker(
            f"amqp://{credentials}@{host}:{port}/", f"http://{credentials}@{host}:{api_port}"
        )


def create_database(server_url: str, name: str) -> str:
    async def run() -> None:
        engine = create_async_engine(server_url, isolation_level="AUTOCOMMIT")
        async with engine.connect() as connection:
            await connection.execute(text(f'DROP DATABASE IF EXISTS "{name}"'))
            await connection.execute(text(f'CREATE DATABASE "{name}"'))
        await engine.dispose()

    asyncio.run(run())
    return f"{server_url.rsplit('/', 1)[0]}/{name}"


def alembic_config(database_url: str) -> Config:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "alembic"))
    config.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    return config


def migrate(database_url: str, revision: str = "head") -> None:
    command.upgrade(alembic_config(database_url), revision)


def downgrade(database_url: str, revision: str = "base") -> None:
    command.downgrade(alembic_config(database_url), revision)
