"""Controlled loopback receiver with a local, durable business-effect ledger."""

import asyncio
import os
import sqlite3
import time
from collections.abc import Awaitable, Callable
from contextlib import asynccontextmanager, closing
from pathlib import Path
from typing import Annotated
from uuid import UUID

import uvicorn
from fastapi import Depends, FastAPI, HTTPException, Request, Response
from fastapi.responses import RedirectResponse
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.config import Settings
from app.signing import IDENTITIES, VerificationKey, verify
from app.signing_keys import demo_lookup


def initialize(path: Path) -> None:
    with closing(sqlite3.connect(path)) as db:
        db.execute("PRAGMA journal_mode=WAL")
        db.executescript("""
            CREATE TABLE IF NOT EXISTS processed_events (event_id TEXT PRIMARY KEY);
            CREATE TABLE IF NOT EXISTS demo_requests (
                scenario TEXT NOT NULL, event_id TEXT NOT NULL, attempts INTEGER NOT NULL,
                PRIMARY KEY (scenario, event_id)
            );
            CREATE TABLE IF NOT EXISTS business_effects (
                id INTEGER PRIMARY KEY,
                event_id TEXT NOT NULL REFERENCES processed_events(event_id)
            );
        """)


def record_effect(path: Path, event_id: UUID | str, producer_id: UUID | None = None) -> bool:
    """Commit the idempotency key and the simulated business effect together."""
    identity = f"{producer_id}:{event_id}" if producer_id else str(event_id)
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA foreign_keys=ON")
        inserted = db.execute(
            """INSERT INTO processed_events SELECT ?
               WHERE NOT EXISTS (SELECT 1 FROM processed_events WHERE event_id = ?)
               ON CONFLICT DO NOTHING""",
            (identity, str(event_id)),
        ).rowcount
        if inserted:
            db.execute("INSERT INTO business_effects(event_id) VALUES (?)", (identity,))
    return bool(inserted)


def next_demo_attempt(path: Path, scenario: str, event_id: str) -> int:
    with closing(sqlite3.connect(path)) as db, db:
        return db.execute(
            """
            INSERT INTO demo_requests VALUES (?, ?, 1)
            ON CONFLICT (scenario, event_id) DO UPDATE SET attempts = attempts + 1
            RETURNING attempts
        """,
            (scenario, str(event_id)),
        ).fetchone()[0]


def create_receiver(
    path: Path,
    *,
    lookup: Callable[[UUID], Awaitable[VerificationKey | None]],
    latency: float = 0,
    lost_response_delay: float = 5,
    tolerance: int = 300,
    close: Callable[[], Awaitable[None]] | None = None,
) -> FastAPI:
    if not 1 <= tolerance <= 3600:
        raise ValueError("Invalid webhook signature tolerance")

    async def authenticated(request: Request) -> tuple[UUID, UUID]:
        headers = request.headers
        required = (*IDENTITIES, "Timestamp", "Signature")
        if any(len(headers.getlist(f"X-Webhook-{name}")) != 1 for name in required):
            raise HTTPException(401, "Invalid webhook authentication")
        try:
            key_id = UUID(headers["X-Webhook-Key-Id"])
        except ValueError as exc:
            raise HTTPException(401, "Invalid webhook authentication") from exc
        key = await lookup(key_id)
        if key is None:
            raise HTTPException(401, "Invalid webhook authentication")
        body = bytearray()
        async for chunk in request.stream():
            if len(body) + len(chunk) > 256 * 1024:
                raise HTTPException(413, "Webhook body too large")
            body.extend(chunk)
        try:
            event_id = verify(headers, bytes(body), key, int(time.time()), tolerance)
        except ValueError as exc:
            raise HTTPException(401, "Invalid webhook authentication") from exc
        return event_id, key.producer_id

    Authenticated = Annotated[tuple[UUID, UUID], Depends(authenticated)]

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await asyncio.to_thread(initialize, path)
        try:
            yield
        finally:
            if close:
                await close()

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)

    @app.get("/health", status_code=204)
    async def health() -> Response:
        return Response(status_code=204)

    @app.post("/webhook", status_code=204)
    @app.post("/slow", status_code=204)
    async def receive(
        event: Authenticated,
        request: Request,
    ) -> Response:
        if latency:
            await asyncio.sleep(latency)
        await asyncio.to_thread(record_effect, path, *event)
        if request.url.path == "/slow":
            await asyncio.sleep(lost_response_delay)
        return Response(status_code=204)

    @app.post("/lost-response", status_code=204)
    async def lost_response(event: Authenticated) -> Response:
        applied = await asyncio.to_thread(record_effect, path, *event)
        if applied:
            await asyncio.sleep(lost_response_delay)
        return Response(status_code=204)

    @app.post("/failure", status_code=503)
    async def fail(_event: Authenticated) -> Response:
        return Response(status_code=503)

    @app.post("/redirect", status_code=307)
    async def redirect(_event: Authenticated) -> RedirectResponse:
        return RedirectResponse("/webhook", status_code=307)

    @app.post("/sequence/{scenario}")
    async def sequence(
        scenario: str,
        event: Authenticated,
    ) -> Response:
        if scenario == "permanent":
            return Response(status_code=400)
        if scenario == "exhaust":
            return Response(status_code=503)
        if scenario not in {"transient", "limited", "outage", "repair", "timeout"}:
            raise HTTPException(404)
        attempt = await asyncio.to_thread(
            next_demo_attempt, path, scenario, f"{event[1]}:{event[0]}"
        )
        if scenario == "transient" and attempt <= 2:
            return Response(status_code=503)
        if scenario in {"limited", "outage"} and attempt == 1:
            delay = "5" if scenario == "outage" else "1"
            return Response(status_code=429, headers={"Retry-After": delay})
        if scenario == "repair" and attempt == 1:
            return Response(status_code=400)
        if scenario == "timeout" and attempt == 1:
            await asyncio.sleep(lost_response_delay)
        await asyncio.to_thread(record_effect, path, *event)
        return Response(status_code=200)

    return app


def main() -> None:
    if os.getenv("ENVIRONMENT") not in {"development", "test"}:
        raise SystemExit("Demo receiver requires development or test environment")
    if os.getenv("DELIVERY_DEMO_MODE") != "true":
        raise SystemExit("Demo receiver requires DELIVERY_DEMO_MODE=true")
    path = Path(os.getenv("DEMO_RECEIVER_DB", "demo-receiver.sqlite3"))
    settings = Settings()  # type: ignore[call-arg]
    if settings.signing_master_key is None:
        raise SystemExit("Demo receiver requires SIGNING_MASTER_KEY")
    engine = create_async_engine(str(settings.database_url), hide_parameters=True)
    app = create_receiver(
        path,
        lookup=demo_lookup(async_sessionmaker(engine), settings.signing_master_key),
        tolerance=int(os.getenv("DEMO_SIGNATURE_TOLERANCE", "300")),
        close=engine.dispose,
    )
    uvicorn.run(app, host="127.0.0.1", port=9081, access_log=False)


if __name__ == "__main__":
    main()
