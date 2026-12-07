import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import AsyncExitStack, asynccontextmanager

import asyncpg
from fastapi import FastAPI, Request
from pydantic import BaseModel
from redis.asyncio import Redis
from redis.exceptions import RedisError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from starlette.responses import JSONResponse

from app.api.router import EventBodyLimit, router
from app.config import Settings
from app.errors import install_error_handlers


async def probe_postgres(engine: AsyncEngine) -> None:
    async with engine.connect() as connection:
        await connection.execute(text("SELECT 1"))


async def probe_ingestion(engine: AsyncEngine) -> None:
    async with engine.connect() as connection:
        await connection.execute(text("SELECT 1 FROM events LIMIT 0"))


async def dependency_available(
    probe: Callable[[], Awaitable[object]], deadline_seconds: float
) -> bool:
    try:
        async with asyncio.timeout(deadline_seconds):
            await probe()
    except (
        TimeoutError,
        OSError,
        SQLAlchemyError,
        RedisError,
        asyncpg.PostgresError,
        asyncpg.InterfaceError,
    ):
        return False
    return True


class Readiness(BaseModel):
    ready: bool
    postgres: bool
    redis: bool


def create_app(settings: Settings | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        config = settings if settings is not None else Settings()  # type: ignore[call-arg]
        async with AsyncExitStack() as resources:
            engine = create_async_engine(
                str(config.database_url),
                pool_pre_ping=True,
                isolation_level="READ COMMITTED",
                connect_args={"timeout": config.health_timeout_seconds},
                hide_parameters=True,
            )
            resources.push_async_callback(engine.dispose)
            redis = Redis.from_url(
                str(config.redis_url),
                socket_connect_timeout=config.health_timeout_seconds,
                socket_timeout=config.health_timeout_seconds,
            )
            resources.push_async_callback(redis.aclose)
            app.state.settings = config
            app.state.session_factory = async_sessionmaker(engine, expire_on_commit=False)
            app.state.engine = engine
            app.state.redis = redis
            app.state.health_timeout = config.health_timeout_seconds
            yield

    app = FastAPI(title="Reliable Webhook Engine", version="0.2.0", lifespan=lifespan)

    install_error_handlers(app)
    app.add_middleware(EventBodyLimit)
    app.include_router(router)

    @app.get("/health", tags=["health"])
    async def health() -> dict[str, str]:
        return {"status": "ok"}

    @app.get(
        "/ready",
        tags=["health"],
        response_model=Readiness,
        responses={503: {"model": Readiness, "description": "A dependency is unavailable"}},
    )
    async def ready(request: Request) -> Readiness | JSONResponse:
        state = request.app.state
        postgres_ok, redis_ok = await asyncio.gather(
            dependency_available(lambda: probe_postgres(state.engine), state.health_timeout),
            dependency_available(state.redis.ping, state.health_timeout),
        )
        result = Readiness(ready=postgres_ok and redis_ok, postgres=postgres_ok, redis=redis_ok)
        if result.ready:
            return result
        return JSONResponse(result.model_dump(), status_code=503)

    @app.get(
        "/ready/ingestion",
        tags=["health"],
        responses={503: {"description": "PostgreSQL or the ingestion schema is unavailable"}},
    )
    async def ingestion_ready(request: Request) -> JSONResponse:
        state = request.app.state
        ready = await dependency_available(
            lambda: probe_ingestion(state.engine), state.health_timeout
        )
        return JSONResponse({"ready": ready, "postgres": ready}, status_code=200 if ready else 503)

    return app


app = create_app()
