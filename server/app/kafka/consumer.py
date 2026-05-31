import asyncio
import json
import logging

from aiokafka import AIOKafkaConsumer

from app.config import settings
from app.kafka.event_router import route_event
from app.observability.metrics import kafka_consumer_lag, kafka_events_consumed_total

logger = logging.getLogger(__name__)


async def consume() -> None:
    consumer = AIOKafkaConsumer(
        settings.KAFKA_TOPIC_INBOX,
        bootstrap_servers=settings.KAFKA_BOOTSTRAP_SERVERS,
        group_id=settings.KAFKA_GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
    )
    await consumer.start()
    logger.info("Kafka consumer started", extra={"topic": settings.KAFKA_TOPIC_INBOX})

    try:
        async for msg in consumer:
            try:
                event = json.loads(msg.value)
                kafka_events_consumed_total.labels(table="processing_inbox", operation="INSERT").inc()
                await route_event(event)
                await consumer.commit()
            except Exception as exc:
                logger.error(
                    "Event processing failed",
                    extra={"offset": msg.offset, "error": str(exc)},
                    exc_info=True,
                )
    finally:
        await consumer.stop()
        logger.info("Kafka consumer stopped")
