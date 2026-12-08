"""Controlled loopback receiver used only for delivery demonstrations."""

import asyncio
import os

import uvicorn
from fastapi import FastAPI, Response
from fastapi.responses import RedirectResponse

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)


@app.get("/health", status_code=204)
async def health() -> Response:
    return Response(status_code=204)


@app.post("/webhook", status_code=204)
async def receive() -> Response:
    return Response(status_code=204)


@app.post("/failure", status_code=503)
async def fail() -> Response:
    return Response(status_code=503)


@app.post("/redirect", status_code=307)
async def redirect() -> RedirectResponse:
    return RedirectResponse("/webhook", status_code=307)


@app.post("/slow", status_code=204)
async def slow_response() -> Response:
    await asyncio.sleep(5)
    return Response(status_code=204)


def main() -> None:
    if os.getenv("ENVIRONMENT") not in {"development", "test"}:
        raise SystemExit("Demo receiver requires development or test environment")
    if os.getenv("DELIVERY_DEMO_MODE") != "true":
        raise SystemExit("Demo receiver requires DELIVERY_DEMO_MODE=true")
    uvicorn.run(app, host="127.0.0.1", port=9081, access_log=False)


if __name__ == "__main__":
    main()
