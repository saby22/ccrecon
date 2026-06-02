from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from prometheus_client import make_asgi_app

from app.api.exceptions import app_error_handler
from app.api.middleware.request_id import RequestIdMiddleware
from app.api.routers import cards, reconciliation, setup, summary, transactions, webhook
from app.exceptions import AppError
from app.observability.logging import setup_logging
from app.observability.tracing import instrument_app, setup_tracing
from app.config import settings


def create_app() -> FastAPI:
    setup_logging()
    setup_tracing()

    app = FastAPI(title="CCRecon API", version="0.1.0")

    app.add_middleware(RequestIdMiddleware)
    app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])

    app.add_exception_handler(AppError, app_error_handler)

    app.include_router(webhook.router)
    app.include_router(setup.router)
    app.include_router(cards.router)
    app.include_router(transactions.router)
    app.include_router(summary.router)
    app.include_router(reconciliation.router)

    # Prometheus metrics endpoint
    metrics_app = make_asgi_app()
    app.mount("/metrics", metrics_app)

    @app.get("/health")
    async def health():
        return {"status": "ok"}

    instrument_app(app)
    return app


app = create_app()
