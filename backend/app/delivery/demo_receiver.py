"""Controlled loopback receiver with a local, durable business-effect ledger."""

import asyncio
import os
import sqlite3
from contextlib import asynccontextmanager, closing
from pathlib import Path
from typing import Annotated
from uuid import UUID

import uvicorn
from fastapi import FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import RedirectResponse
from pydantic import BaseModel


class Envelope(BaseModel):
    id: UUID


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


def record_effect(path: Path, event_id: UUID) -> bool:
    """Commit the idempotency key and the simulated business effect together."""
    with closing(sqlite3.connect(path)) as db, db:
        db.execute("PRAGMA foreign_keys=ON")
        inserted = db.execute(
            "INSERT INTO processed_events VALUES (?) ON CONFLICT DO NOTHING", (str(event_id),)
        ).rowcount
        if inserted:
            db.execute("INSERT INTO business_effects(event_id) VALUES (?)", (str(event_id),))
    return bool(inserted)


def next_demo_attempt(path: Path, scenario: str, event_id: UUID) -> int:
    with closing(sqlite3.connect(path)) as db, db:
        return db.execute(
            """
            INSERT INTO demo_requests VALUES (?, ?, 1)
            ON CONFLICT (scenario, event_id) DO UPDATE SET attempts = attempts + 1
            RETURNING attempts
        """,
            (scenario, str(event_id)),
        ).fetchone()[0]


def create_receiver(path: Path, *, latency: float = 0, lost_response_delay: float = 5) -> FastAPI:
    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        await asyncio.to_thread(initialize, path)
        yield

    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None, lifespan=lifespan)

    @app.get("/health", status_code=204)
    async def health() -> Response:
        return Response(status_code=204)

    @app.post("/webhook", status_code=204)
    @app.post("/slow", status_code=204)
    async def receive(
        envelope: Envelope,
        x_webhook_event_id: Annotated[UUID, Header()],
        request: Request,
    ) -> Response:
        if envelope.id != x_webhook_event_id:
            raise HTTPException(422, "Event identity mismatch")
        if latency:
            await asyncio.sleep(latency)
        await asyncio.to_thread(record_effect, path, envelope.id)
        if request.url.path == "/slow":
            await asyncio.sleep(lost_response_delay)
        return Response(status_code=204)

    @app.post("/lost-response", status_code=204)
    async def lost_response(
        envelope: Envelope, x_webhook_event_id: Annotated[UUID, Header()]
    ) -> Response:
        if envelope.id != x_webhook_event_id:
            raise HTTPException(422, "Event identity mismatch")
        applied = await asyncio.to_thread(record_effect, path, envelope.id)
        if applied:
            await asyncio.sleep(lost_response_delay)
        return Response(status_code=204)

    @app.post("/failure", status_code=503)
    async def fail() -> Response:
        return Response(status_code=503)

    @app.post("/redirect", status_code=307)
    async def redirect() -> RedirectResponse:
        return RedirectResponse("/webhook", status_code=307)

    @app.post("/sequence/{scenario}")
    async def sequence(
        scenario: str,
        envelope: Envelope,
        x_webhook_event_id: Annotated[UUID, Header()],
    ) -> Response:
        if envelope.id != x_webhook_event_id:
            raise HTTPException(422, "Event identity mismatch")
        if scenario == "permanent":
            return Response(status_code=400)
        if scenario == "exhaust":
            return Response(status_code=503)
        if scenario not in {"transient", "limited", "outage", "repair", "timeout"}:
            raise HTTPException(404)
        attempt = await asyncio.to_thread(next_demo_attempt, path, scenario, envelope.id)
        if scenario == "transient" and attempt <= 2:
            return Response(status_code=503)
        if scenario in {"limited", "outage"} and attempt == 1:
            delay = "5" if scenario == "outage" else "1"
            return Response(status_code=429, headers={"Retry-After": delay})
        if scenario == "repair" and attempt == 1:
            return Response(status_code=400)
        if scenario == "timeout" and attempt == 1:
            await asyncio.sleep(lost_response_delay)
        await asyncio.to_thread(record_effect, path, envelope.id)
        return Response(status_code=200)

    return app


def main() -> None:
    if os.getenv("ENVIRONMENT") not in {"development", "test"}:
        raise SystemExit("Demo receiver requires development or test environment")
    if os.getenv("DELIVERY_DEMO_MODE") != "true":
        raise SystemExit("Demo receiver requires DELIVERY_DEMO_MODE=true")
    path = Path(os.getenv("DEMO_RECEIVER_DB", "demo-receiver.sqlite3"))
    uvicorn.run(create_receiver(path), host="127.0.0.1", port=9081, access_log=False)


if __name__ == "__main__":
    main()
