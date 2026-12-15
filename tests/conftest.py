"""Shared pytest fixtures for PostgreSQL integration tests."""

import os
from collections.abc import Iterator
from pathlib import Path

import pytest
from alembic.config import Config
from sqlalchemy import Engine, text

from alembic import command
from orchestrator.client import Client
from orchestrator.config import get_settings
from orchestrator.db import create_db_engine
from orchestrator.registry import clear_registry

DEFAULT_TEST_DATABASE_URL = (
    "postgresql+psycopg://orchestrator:orchestrator@localhost:5433/orchestrator_test"
)


@pytest.fixture(scope="session")
def test_database_url() -> str:
    """Return the PostgreSQL connection URL for the isolated test database."""
    return os.environ.get("TEST_DATABASE_URL", DEFAULT_TEST_DATABASE_URL)


@pytest.fixture(scope="session")
def db_engine(test_database_url: str) -> Iterator[Engine]:
    """Run Alembic migrations once per session against orchestrator_test."""
    previous_db_url = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = test_database_url
    get_settings.cache_clear()

    repo_root = Path(__file__).resolve().parent.parent
    alembic_cfg = Config(str(repo_root / "alembic.ini"))
    alembic_cfg.set_main_option("script_location", str(repo_root / "alembic"))
    command.upgrade(alembic_cfg, "head")

    engine = create_db_engine(test_database_url)
    try:
        yield engine
    finally:
        engine.dispose()
        if previous_db_url is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous_db_url
        get_settings.cache_clear()


@pytest.fixture
def clean_db(db_engine: Engine) -> Iterator[Engine]:
    """Truncate all workflow tables before each integration test."""
    with db_engine.begin() as conn:
        conn.execute(
            text("TRUNCATE TABLE step_dependencies, steps, workflows RESTART IDENTITY CASCADE")
        )
    yield db_engine


@pytest.fixture
def client(clean_db: Engine, test_database_url: str) -> Iterator[Client]:
    """Provide a Client connected to the clean test database."""
    c = Client(test_database_url)
    try:
        yield c
    finally:
        c.close()


@pytest.fixture
def isolated_registry() -> Iterator[None]:
    """Clear the global step registry before and after a test."""
    clear_registry()
    yield
    clear_registry()
