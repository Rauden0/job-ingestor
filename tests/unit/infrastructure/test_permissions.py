import re
from pathlib import Path

import pytest

from job_ingestor.infrastructure.rabbitmq.messages import (
    REPEATER_POSTINGS_QUEUE,
    dead_letter_queue,
    retry_queue,
)
from job_ingestor.infrastructure.rabbitmq.permissions import (
    EXCHANGES,
    WORK_QUEUES,
    ingestor_permissions,
    set_permissions_command,
)

DEPLOY_README = Path(__file__).parents[3] / "deploy" / "README.md"

OWN = (
    *EXCHANGES,
    *WORK_QUEUES,
    *(retry_queue(queue, attempt) for queue in WORK_QUEUES for attempt in (1, 2, 3)),
    *(dead_letter_queue(queue) for queue in WORK_QUEUES),
)
FOREIGN = (
    "jobmatcher.events",
    "repeater.spy",
    "ingestor.crawl.requested.evil",
    f"{REPEATER_POSTINGS_QUEUE}.retry.",
    "xjobs",
    "jobs.x",
    "amq.topic",
)


def granted(pattern: str, name: str) -> bool:
    return re.fullmatch(pattern, name) is not None


@pytest.mark.parametrize("name", OWN)
def test_ingestor_may_use_its_own_exchanges_and_queues(name: str) -> None:
    permissions = ingestor_permissions()
    assert granted(permissions.configure, name)
    assert granted(permissions.write, name)
    assert granted(permissions.read, name)


@pytest.mark.parametrize("name", FOREIGN)
def test_ingestor_may_use_nothing_else(name: str) -> None:
    permissions = ingestor_permissions()
    assert not granted(permissions.configure, name)
    assert not granted(permissions.write, name)
    assert not granted(permissions.read, name)


def test_ingestor_may_only_publish_to_the_default_exchange() -> None:
    permissions = ingestor_permissions()
    assert granted(permissions.write, "amq.default")
    assert not granted(permissions.configure, "amq.default")
    assert not granted(permissions.read, "amq.default")


def test_deploy_readme_grants_exactly_these_permissions() -> None:
    assert set_permissions_command("ingestor") in DEPLOY_README.read_text(encoding="utf-8")
