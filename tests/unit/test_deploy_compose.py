from pathlib import Path
from typing import Any

import pytest
import yaml

COMPOSE = Path(__file__).parents[2] / "deploy" / "docker-compose.yml"
SERVICES: dict[str, Any] = yaml.safe_load(COMPOSE.read_text(encoding="utf-8"))["services"]
APP_SERVICES = ("migrate", "api", "planner", "crawler", "repeater")


@pytest.mark.parametrize(
    ("secret", "holders"),
    [
        ("JOBMATCHER_INGEST_TOKEN", {"repeater"}),
        ("ADMIN_API_KEY", {"api"}),
        ("AMQP_URL", {"planner", "crawler", "repeater"}),
        ("POSTGRES_PASSWORD", set()),
    ],
)
def test_a_secret_of_the_env_file_reaches_only_the_services_that_use_it(
    secret: str, holders: set[str]
) -> None:
    reached = {n for n in APP_SERVICES if SERVICES[n].get("environment", {}).get(secret) != ""}

    assert reached == holders


def test_every_service_reading_the_env_file_is_checked() -> None:
    assert {n for n, service in SERVICES.items() if "env_file" in service} == set(APP_SERVICES)
