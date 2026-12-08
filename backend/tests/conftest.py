import os
from collections.abc import AsyncIterator
from pathlib import Path
from uuid import uuid4

import pytest_asyncio
from alembic import command
from alembic.config import Config
from app.config import Settings
from sqlalchemy import text
from sqlalchemy.engine import Connection, make_url
from sqlalchemy.ext.asyncio import create_async_engine
from sqlalchemy.pool import NullPool

ADMIN_TOKEN = "test-admin-credential-with-32-characters"


def migrate(connection: Connection) -> None:
    config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
    config.attributes["connection"] = connection
    command.upgrade(config, "head")


@pytest_asyncio.fixture
async def settings() -> AsyncIterator[Settings]:
    """Use a fresh database with the real migration for every case."""
    base = make_url(os.environ["DATABASE_URL"])
    database = f"webhook_test_{uuid4().hex}"
    control = create_async_engine(base, isolation_level="AUTOCOMMIT", poolclass=NullPool)
    try:
        async with control.connect() as connection:
            await connection.execute(text(f'CREATE DATABASE "{database}"'))
        url = base.set(database=database)
        engine = create_async_engine(url)
        try:
            async with engine.connect() as connection:
                await connection.run_sync(migrate)
        finally:
            await engine.dispose()
        yield Settings(
            database_url=url.render_as_string(hide_password=False),
            redis_url=os.environ["REDIS_URL"],
            admin_api_key=ADMIN_TOKEN,
            health_timeout_seconds=0.4,
        )
    finally:
        async with control.connect() as connection:
            await connection.execute(text(f'DROP DATABASE IF EXISTS "{database}" WITH (FORCE)'))
        await control.dispose()
