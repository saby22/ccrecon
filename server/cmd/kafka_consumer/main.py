"""Kafka consumer entrypoint."""

import asyncio
import logging

from app.config import settings
from app.kafka.consumer import TopicConfig, build_inbox_deserializer, build_transactions_deserializer, consume_many
from app.kafka.processing_inbox import handle as handle_inbox
from app.kafka.processing_transactions import handle as handle_transactions
from app.observability.logging import setup_logging
from app.observability.tracing import setup_tracing

setup_logging()
setup_tracing(settings.OTEL_SERVICE_NAME)
logger = logging.getLogger(__name__)

if __name__ == "__main__":
    logger.info("Kafka consumer starting")
    asyncio.run(consume_many([
        TopicConfig(
            topic=settings.KAFKA_TOPIC,
            deserializer=build_inbox_deserializer(),
            handler=handle_inbox,
            skip_op=lambda e: e.__op != "c",
            metric_table="processing_inbox",
        ),
        TopicConfig(
            topic=settings.KAFKA_TOPIC_TRANSACTIONS,
            deserializer=build_transactions_deserializer(),
            handler=handle_transactions,
            skip_op=lambda e: e.__op != "c",
            metric_table="transactions",
        ),
    ]))
