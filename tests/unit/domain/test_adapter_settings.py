import pytest

from job_ingestor.domain.adapter_settings import (
    CountSetting,
    SettingSpec,
    TemplateSetting,
    validate_settings,
    validate_values,
)
from job_ingestor.domain.errors import InvalidAdapterSetting
from job_ingestor.domain.result import Err, Ok

SPECS: tuple[SettingSpec, ...] = (
    TemplateSetting("api_url", frozenset({"slug"})),
    CountSetting("page_size"),
)
VALID = {"api_url": "https://{slug}.example.com/jobs", "page_size": 20}

NO_CONVERSION = "a placeholder takes no format spec or conversion, write {name} alone"


def test_complete_valid_settings_pass() -> None:
    assert validate_settings("x", SPECS, VALID) == Ok(VALID)


def test_template_may_drop_placeholders() -> None:
    assert validate_settings("x", SPECS, {**VALID, "api_url": "https://fixed.example.com"})


def test_missing_setting_makes_adapter_unusable() -> None:
    result = validate_settings("x", SPECS, {"page_size": 20})
    assert result == Err(InvalidAdapterSetting("x", "api_url", "missing"))


def test_partial_values_are_valid_for_an_update() -> None:
    assert validate_values("x", SPECS, {"page_size": 50}) == Ok({"page_size": 50})


@pytest.mark.parametrize(
    ("name", "value", "reason"),
    [
        ("unknown", "x", "unknown setting"),
        ("page_size", 0, "must be at least 1"),
        ("page_size", True, "must be an integer"),
        ("page_size", "20", "must be an integer"),
        ("api_url", 5, "must be a non-empty string"),
        ("api_url", "  ", "must be a non-empty string"),
        ("api_url", "https://{slug", "malformed placeholder braces"),
        ("api_url", "https://{}.x", "unsupported placeholder {}, allowed: {slug}"),
        ("api_url", "https://{tenant}.x", "unsupported placeholder {tenant}, allowed: {slug}"),
        ("api_url", "https://x/{slug:>100000000}", NO_CONVERSION),
        ("api_url", "https://x/{slug!r}", NO_CONVERSION),
        ("api_url", "https://x/{slug:{slug}}", NO_CONVERSION),
    ],
)
def test_invalid_values_are_rejected(name: str, value: object, reason: str) -> None:
    result = validate_values("x", SPECS, {name: value})
    assert result == Err(InvalidAdapterSetting("x", name, reason))
