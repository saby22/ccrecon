class AppError(Exception):
    """Base domain exception. Maps to an HTTP Problem Detail response."""

    http_status: int = 500
    error_type: str = "about:blank"
    title: str = "Internal Server Error"

    def __init__(self, detail: str, instance: str | None = None) -> None:
        self.detail = detail
        self.instance = instance
        super().__init__(detail)


class ValidationError(AppError):
    http_status = 400
    error_type = "https://ccrecon.app/errors/validation"
    title = "Validation Error"


class NotFoundError(AppError):
    http_status = 404
    error_type = "https://ccrecon.app/errors/not-found"
    title = "Not Found"


class ConflictError(AppError):
    http_status = 409
    error_type = "https://ccrecon.app/errors/conflict"
    title = "Conflict"


class ExternalServiceError(AppError):
    http_status = 502
    error_type = "https://ccrecon.app/errors/external-service"
    title = "External Service Error"


class MonthLockedError(ConflictError):
    http_status = 403
    error_type = "https://ccrecon.app/errors/month-locked"
    title = "Month Is Closed"


class DuplicateError(ConflictError):
    error_type = "https://ccrecon.app/errors/duplicate"
    title = "Duplicate Resource"


class UnknownSenderError(ValidationError):
    error_type = "https://ccrecon.app/errors/unknown-sender"
    title = "Unknown SMS Sender"
