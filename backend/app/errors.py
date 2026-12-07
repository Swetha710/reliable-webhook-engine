import logging
from typing import Any

import asyncpg
from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from sqlalchemy.exc import DBAPIError, SQLAlchemyError
from sqlalchemy.exc import TimeoutError as PoolTimeout
from starlette.exceptions import HTTPException as StarletteHTTPException

logger = logging.getLogger(__name__)


class APIError(HTTPException):
    def __init__(self, status: int, code: str, message: str) -> None:
        self.code = code
        headers = {"WWW-Authenticate": "Bearer"} if status == 401 else None
        super().__init__(status, message, headers)


def response(status: int, code: str, message: str, **kwargs: Any) -> JSONResponse:
    return JSONResponse({"error": {"code": code, "message": message}}, status, **kwargs)


def database_unavailable(exc: Exception) -> bool:
    if isinstance(exc, PoolTimeout | TimeoutError | OSError):
        return True
    original = exc.orig if isinstance(exc, DBAPIError) else exc
    state = getattr(original, "sqlstate", None) or ""
    return (
        isinstance(exc, DBAPIError)
        and exc.connection_invalidated
        or state.startswith(("08", "28"))
        or state in {"3D000", "53300", "57P01", "57P02", "57P03"}
    )


def install_error_handlers(app: FastAPI) -> None:
    async def http_error(_: Request, exc: StarletteHTTPException) -> JSONResponse:
        if isinstance(exc, APIError):
            return response(exc.status_code, exc.code, exc.detail, headers=exc.headers)
        return response(exc.status_code, "http_error", "Request failed", headers=exc.headers)

    async def invalid_request(_: Request, _exc: RequestValidationError) -> JSONResponse:
        return response(422, "invalid_request", "Request validation failed")

    async def database_error(_: Request, exc: Exception) -> JSONResponse:
        if database_unavailable(exc):
            return response(503, "database_unavailable", "PostgreSQL is unavailable")
        logger.error("Database operation failed (%s)", type(exc).__name__)
        return response(500, "internal_error", "An internal error occurred")

    async def unexpected_error(_: Request, exc: Exception) -> JSONResponse:
        logger.error("Unexpected request failure (%s)", type(exc).__name__)
        return response(500, "internal_error", "An internal error occurred")

    app.add_exception_handler(StarletteHTTPException, http_error)
    app.add_exception_handler(RequestValidationError, invalid_request)
    for error_type in (SQLAlchemyError, asyncpg.PostgresError, asyncpg.InterfaceError, OSError):
        app.add_exception_handler(error_type, database_error)
    app.add_exception_handler(Exception, unexpected_error)
