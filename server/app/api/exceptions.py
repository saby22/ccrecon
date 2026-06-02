from fastapi import Request
from fastapi.responses import JSONResponse

from app.exceptions import AppError

PROBLEM_CONTENT_TYPE = "application/problem+json"


def _problem_response(exc: AppError, request: Request) -> JSONResponse:
    """RFC 9457 Problem Details response."""
    body = {
        "type": exc.error_type,
        "title": exc.title,
        "status": exc.http_status,
        "detail": exc.detail,
        "instance": exc.instance or str(request.url),
    }
    return JSONResponse(
        status_code=exc.http_status,
        content=body,
        media_type=PROBLEM_CONTENT_TYPE,
    )


async def app_error_handler(request: Request, exc: AppError) -> JSONResponse:
    return _problem_response(exc, request)
