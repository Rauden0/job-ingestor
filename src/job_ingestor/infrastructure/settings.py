from typing import Literal, Self

from pydantic import Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

from job_ingestor.log import LogFormat

type LogLevel = Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]

MIN_ADMIN_KEY_LENGTH = 32
PLACEHOLDER_KEYS = frozenset({"change-me", "changeme", "secret", "admin", "password"})


class Settings(BaseSettings):
    model_config = SettingsConfigDict(env_file=".env", extra="ignore", frozen=True)

    database_url: str = "postgresql+asyncpg://ingestor:ingestor@localhost:5432/ingestor"
    amqp_url: str = "amqp://guest:guest@localhost:5672/"
    log_level: LogLevel = "INFO"
    log_format: LogFormat = "text"
    # How long a stopping worker waits for the work it has begun; keep the compose files'
    # stop_grace_period above it.
    shutdown_timeout_s: float = Field(default=30.0, ge=0)
    # Cancelled work gets this long to clean up: hand its message back, forget what it had not
    # published.
    cancel_timeout_s: float = Field(default=5.0, ge=0)
    heartbeat_interval_s: float = Field(default=5.0, gt=0)
    admin_api_key: SecretStr | None = None
    admin_auth_disabled: bool = False

    http_timeout_s: float = Field(default=30.0, gt=0)
    http_max_connections: int = Field(default=50, ge=1)
    http_deadline_s: float = Field(default=120.0, gt=0)
    http_max_response_bytes: int = Field(default=10 * 1024 * 1024, ge=1024)
    http_max_sitemap_bytes: int = Field(default=50 * 1024 * 1024, ge=1024)
    http_allow_private_networks: bool = False
    # Waited after a 429 that names no Retry-After
    http_default_retry_after_s: float = Field(default=60.0, ge=0)
    gzip_from_bytes: int = Field(default=1024, ge=0)
    host_min_interval_s: float = Field(default=0.5, ge=0)
    host_intervals_s: dict[str, float] = {"www.jobs.cz": 1.0, "remoteok.com": 5.0}

    planner_interval_s: float = Field(default=30.0, gt=0)
    planner_batch_size: int = Field(default=100, ge=1)
    crawl_lease_s: int = Field(default=15 * 60, ge=60)
    crawler_prefetch: int = Field(default=4, ge=1)
    # A crawl request and a held repeater event stay unacked meanwhile; RabbitMQ closes the
    # channel of a consumer holding a message longer than its consumer_timeout (30 min by
    # default), so the lease and the hold may not exceed this.
    max_unacked_s: int = Field(default=25 * 60, ge=60)
    # A quorum queue dead-letters a message redelivered more often than this; RabbitMQ 3.13 has
    # no limit of its own (RabbitMQ 4 defaults to 20).
    delivery_limit: int = Field(default=20, ge=1)
    retry_delays_s: tuple[int, ...] = Field(default=(30, 300, 1800), min_length=1)

    jobmatcher_url: str = "http://localhost:8000"
    jobmatcher_ingest_token: SecretStr | None = None
    repeater_concurrency: int = Field(default=1, ge=1)
    repeater_rate_per_s: float = Field(default=2.0, gt=0)
    repeater_timeout_s: float = Field(default=180.0, gt=0)
    repeater_max_hold_s: float = Field(default=900.0, gt=0)
    jobmatcher_probe_timeout_s: float = Field(default=10.0, gt=0)
    breaker_first_pause_s: float = Field(default=5.0, gt=0)
    breaker_max_pause_s: float = Field(default=300.0, gt=0)

    @model_validator(mode="after")
    def _held_messages_fit_the_consumer_timeout(self) -> Self:
        if self.crawl_lease_s > self.max_unacked_s:
            raise ValueError("CRAWL_LEASE_S exceeds MAX_UNACKED_S")
        if self.repeater_max_hold_s > self.max_unacked_s:
            raise ValueError("REPEATER_MAX_HOLD_S exceeds MAX_UNACKED_S")
        if self.breaker_first_pause_s > self.breaker_max_pause_s:
            raise ValueError("BREAKER_FIRST_PAUSE_S exceeds BREAKER_MAX_PAUSE_S")
        return self

    @field_validator("log_level", mode="before")
    @classmethod
    def _upper_log_level(cls, value: object) -> object:
        return value.upper() if isinstance(value, str) else value

    def admin_key(self) -> str | None:
        return _reveal(self.admin_api_key)

    def admin_key_problem(self) -> str | None:
        """Why the API must not start. An unset or empty key never silently opens the
        changing routes; that takes ADMIN_AUTH_DISABLED=true."""
        key = self.admin_key()
        if key is None:
            if self.admin_auth_disabled:
                return None
            return (
                "ADMIN_API_KEY is not set: set a random key of at least "
                f"{MIN_ADMIN_KEY_LENGTH} characters (openssl rand -hex 32), or "
                "ADMIN_AUTH_DISABLED=true for local development"
            )
        if key.lower() in PLACEHOLDER_KEYS or "change-me" in key.lower():
            return "ADMIN_API_KEY is a placeholder value"
        if len(key) < MIN_ADMIN_KEY_LENGTH:
            return f"ADMIN_API_KEY is shorter than {MIN_ADMIN_KEY_LENGTH} characters"
        return None

    def ingest_token(self) -> str | None:
        return _reveal(self.jobmatcher_ingest_token)


def _reveal(secret: SecretStr | None) -> str | None:
    """An empty or blank value counts as unset (`SecretStr("")` is falsy)."""
    value = secret.get_secret_value().strip() if secret is not None else ""
    return value or None
