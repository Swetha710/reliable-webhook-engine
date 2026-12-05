import asyncio
from collections.abc import AsyncIterator

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from redis.exceptions import ConnectionError
from sqlalchemy.exc import OperationalError

from app.config import Settings
from app.main import create_app


@pytest_asyncio.fixture
async def client() -> AsyncIterator[AsyncClient]:
    app = create_app(
        Settings(
            database_url="postgresql+asyncpg://test:test@localhost/test",
            redis_url="redis://localhost:6379/0",
            health_timeout_seconds=0.05,
        )
    )
    async with app.router.lifespan_context(app):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as http:
            yield http


async def available(*_args: object) -> None:
    pass


async def postgres_unavailable(*_args: object) -> None:
    raise OperationalError(None, None, OSError("database unavailable"))


async def redis_unavailable(*_args: object) -> None:
    raise ConnectionError("cache unavailable")


async def hanging(*_args: object) -> None:
    await asyncio.sleep(60)


@pytest.mark.asyncio
async def test_liveness_does_not_require_connections(client: AsyncClient) -> None:
    response = await client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "ok"}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("postgres", "redis", "expected"),
    [
        (available, available, (True, True)),
        (postgres_unavailable, available, (False, True)),
        (available, redis_unavailable, (True, False)),
        (hanging, hanging, (False, False)),
    ],
)
async def test_readiness_reports_dependency_status(
    client: AsyncClient, monkeypatch: pytest.MonkeyPatch, postgres, redis, expected
) -> None:
    monkeypatch.setattr("app.main.probe_postgres", postgres)
    monkeypatch.setattr("redis.asyncio.Redis.ping", redis)
    response = await client.get("/ready")
    assert response.status_code == (200 if all(expected) else 503)
    assert response.json() == {
        "ready": all(expected),
        "postgres": expected[0],
        "redis": expected[1],
    }
