from fastapi import APIRouter
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from app.api import deliveries, endpoints, events, producers
from app.errors import APIError
from app.schemas import ErrorResponse
from app.validation import MAX_EVENT_BODY_BYTES

API_PREFIX = "/api/v1"
router = APIRouter(
    prefix=API_PREFIX,
    responses={
        401: {"model": ErrorResponse, "description": "Invalid credentials"},
        403: {"model": ErrorResponse, "description": "Inactive producer"},
        404: {"model": ErrorResponse, "description": "Resource not found in caller scope"},
        409: {"model": ErrorResponse, "description": "Conflict"},
        413: {"model": ErrorResponse, "description": "Event request body too large"},
        422: {"model": ErrorResponse, "description": "Invalid request"},
        500: {"model": ErrorResponse, "description": "Internal error"},
        503: {"model": ErrorResponse, "description": "PostgreSQL unavailable"},
    },
)
for resource in (producers, endpoints, events, deliveries):
    router.include_router(resource.router)


class EventBodyLimit:
    """Bound bytes read by FastAPI before JSON decoding, including chunked uploads."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if (
            scope["type"] != "http"
            or scope["method"] != "POST"
            or scope["path"].removeprefix(scope.get("root_path", "")) != f"{API_PREFIX}/events"
        ):
            await self.app(scope, receive, send)
            return
        size = 0

        async def bounded_receive() -> Message:
            nonlocal size
            message = await receive()
            if message["type"] == "http.request":
                size += len(message.get("body", b""))
                if size > MAX_EVENT_BODY_BYTES:
                    raise APIError(413, "body_too_large", "Event request body exceeds 128 KiB")
            return message

        await self.app(scope, bounded_receive, send)
