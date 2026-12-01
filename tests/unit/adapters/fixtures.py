import json
from pathlib import Path

FIXTURES = Path(__file__).parent.parent / "fixtures"


def fixture(name: str) -> str:
    return (FIXTURES / name).read_text(encoding="utf-8")


def json_fixture(name: str) -> object:
    """A payload recorded from the live API, long descriptions shortened."""
    return json.loads(fixture(name))
