from fastapi import Request
from fastapi.responses import JSONResponse

from app.exceptions import (
    AppError, ConflictError, MonthLockedError, NotFoundError, ValidationError,
)


async def app_error_handler(request: Request, exc: AppError) -> JSONResponse:
    if isinstance(exc, MonthLockedError):
        return JSONResponse(status_code=403, content={"detail": exc.message})
    if isinstance(exc, NotFoundError):
        return JSONResponse(status_code=404, content={"detail": exc.message})
    if isinstance(exc, ConflictError):
        return JSONResponse(status_code=409, content={"detail": exc.message})
    if isinstance(exc, ValidationError):
        return JSONResponse(status_code=400, content={"detail": exc.message})
    return JSONResponse(status_code=500, content={"detail": exc.message})
