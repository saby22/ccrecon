"""Kafka consumer entrypoint — reads CDC events from processing_inbox, starts Temporal workflows."""

import asyncio
import logging

from app.config import settings
from app.kafka.consumer import consume
from app.observability.logging import setup_logging
from app.observability.tracing import setup_tracing

setup_logging()
setup_tracing(settings.OTEL_SERVICE_NAME)
logger = logging.getLogger(__name__)

if __name__ == "__main__":
    logger.info("Kafka consumer starting")
    asyncio.run(consume())
