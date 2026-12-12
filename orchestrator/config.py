"""Application configuration loaded from environment variables and .env."""

from functools import lru_cache

from pydantic import AliasChoices, Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Typed runtime settings following the 12-factor app pattern."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_prefix="ORCHESTRATOR_",
        extra="ignore",
    )

    database_url: str = Field(
        default="postgresql+psycopg://orchestrator:orchestrator@localhost:5433/orchestrator",
        validation_alias=AliasChoices("DATABASE_URL", "ORCHESTRATOR_DATABASE_URL"),
        description="SQLAlchemy PostgreSQL connection URL.",
    )
    poll_interval_seconds: float = Field(
        default=1.0,
        gt=0,
        description="How long an idle worker sleeps when no ready step is available.",
    )
    lease_seconds: int = Field(
        default=30,
        gt=0,
        description="How long a worker holds a claim before its lease expires.",
    )
    heartbeat_interval_seconds: float = Field(
        default=5.0,
        gt=0,
        description="How often a worker renews the lease while executing a step.",
    )
    default_max_claims: int = Field(
        default=10,
        ge=1,
        description="Poison-pill safety cap on total worker claims per step.",
    )


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """Return a cached Settings instance so .env is parsed once per process."""
    return Settings()
