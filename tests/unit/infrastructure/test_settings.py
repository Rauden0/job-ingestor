import pytest
from pydantic import ValidationError

from job_ingestor.infrastructure.settings import Settings


def settings(**values: object) -> Settings:
    return Settings.model_validate(values)


def test_settings_defaults_are_valid() -> None:
    defaults = settings()
    assert defaults.planner_batch_size == 100
    assert defaults.admin_key() is None


def test_log_level_is_case_insensitive() -> None:
    assert settings(log_level="debug").log_level == "DEBUG"


@pytest.mark.parametrize(
    "overrides",
    [
        {"log_level": "verbose"},
        {"planner_batch_size": 0},
        {"crawler_prefetch": 0},
        {"http_timeout_s": 0},
        {"crawl_lease_s": 5},
        {"crawl_lease_s": 3600},
        {"repeater_max_hold_s": 1800},
        {"repeater_rate_per_s": 0},
        {"max_unacked_s": 600},
        {"breaker_first_pause_s": 400},
        {"heartbeat_interval_s": 0},
        {"delivery_limit": 0},
        {"retry_delays_s": ()},
    ],
)
def test_invalid_settings_are_rejected(overrides: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        settings(**overrides)


def test_secrets_are_hidden_from_repr() -> None:
    configured = settings(admin_api_key="admin-secret", jobmatcher_ingest_token="token-secret")
    assert "secret" not in repr(configured)
    assert configured.admin_key() == "admin-secret"
    assert configured.ingest_token() == "token-secret"


@pytest.mark.parametrize(
    ("values", "problem"),
    [
        ({}, "not set"),
        ({"admin_api_key": ""}, "not set"),
        ({"admin_api_key": "  "}, "not set"),
        ({"admin_api_key": "change-me"}, "placeholder"),
        ({"admin_api_key": "x" * 31}, "shorter than 32"),
        ({"admin_api_key": "x" * 32}, None),
        ({"admin_auth_disabled": True}, None),
        ({"admin_auth_disabled": True, "admin_api_key": ""}, None),
    ],
)
def test_admin_key_problem_fails_closed(values: dict[str, object], problem: str | None) -> None:
    found = settings(**values).admin_key_problem()
    if problem is None:
        assert found is None
    else:
        assert found is not None and problem in found


def test_empty_admin_key_counts_as_unset() -> None:
    assert settings(admin_api_key="").admin_key() is None


def test_tunables_default_to_the_values_they_had_in_code() -> None:
    defaults = settings()
    assert (defaults.breaker_first_pause_s, defaults.breaker_max_pause_s) == (5.0, 300.0)
    assert (defaults.heartbeat_interval_s, defaults.cancel_timeout_s) == (5.0, 5.0)
    assert defaults.http_default_retry_after_s == 60.0
    assert defaults.jobmatcher_probe_timeout_s == 10.0
    assert (defaults.delivery_limit, defaults.retry_delays_s) == (20, (30, 300, 1800))
    assert (defaults.max_unacked_s, defaults.gzip_from_bytes) == (25 * 60, 1024)


def test_tunables_are_read_from_the_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("RETRY_DELAYS_S", "[1, 2]")
    monkeypatch.setenv("MAX_UNACKED_S", "2400")
    monkeypatch.setenv("CRAWL_LEASE_S", "2000")
    loaded = Settings()
    assert loaded.retry_delays_s == (1, 2)
    assert loaded.crawl_lease_s == 2000
