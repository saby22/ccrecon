"""
Generic Kafka consumer loop. Supports single topic or multi-topic routing.

Error handling:
  - Schema 404 from SR       → skip + commit (schema deleted; message unrecoverable — never delete SR schemas in prod)
  - Other deserialization    → crash (proto/schema mismatch = code bug, fix + redeploy)
  - Handler failure          → retry KAFKA_DLQ_MAX_RETRIES times with exponential backoff,
                               then publish raw bytes to {topic}.dlq and commit offset
                               (at-least-once for healthy messages, DLQ for stuck ones)
"""

import asyncio
import datetime
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaError, Message, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.schema_registry.protobuf import ProtobufDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext

from app.config import settings
from app.observability.logging import logger
from app.observability.metrics import kafka_event_processing_duration, kafka_events_consumed_total


@dataclass
class TopicConfig:
    topic: str
    deserializer: Any
    handler: Callable[[Any], Awaitable[None]]
    skip_op: Callable[[Any], bool] = lambda _: False
    metric_table: str = "unknown"


class _DLQProducer:
    """Publishes unprocessable messages to {topic}.dlq with diagnostic headers."""

    def __init__(self) -> None:
        self._producer = Producer({"bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS})

    def send(self, msg: Message, error: Exception, attempt: int) -> None:
        dlq_topic = f"{msg.topic()}.dlq"
        headers = [
            ("dlq-original-topic",     msg.topic().encode()),
            ("dlq-original-partition", str(msg.partition()).encode()),
            ("dlq-original-offset",    str(msg.offset()).encode()),
            ("dlq-error-class",        type(error).__name__.encode()),
            ("dlq-error-message",      str(error)[:500].encode()),
            ("dlq-attempts",           str(attempt).encode()),
            ("dlq-failed-at",          datetime.datetime.utcnow().isoformat().encode()),
        ]
        self._producer.produce(
            dlq_topic,
            value=msg.value(),
            key=msg.key(),
            headers=headers,
        )
        self._producer.flush()


_dlq = _DLQProducer()


async def consume_many(topics: list[TopicConfig]) -> None:
    """Single Consumer subscribed to multiple topics, routes by topic name."""
    topic_map = {t.topic: t for t in topics}

    consumer = Consumer({
        "bootstrap.servers": settings.KAFKA_BOOTSTRAP_SERVERS,
        "group.id": settings.KAFKA_GROUP_ID,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "session.timeout.ms": 30000,
        "max.poll.interval.ms": 300000,
    })
    consumer.subscribe(list(topic_map.keys()))

    logger.info("kafka_consumer_started", topics=list(topic_map.keys()), group_id=settings.KAFKA_GROUP_ID)

    try:
        while True:
            msg: Message | None = consumer.poll(timeout=1.0)
            if msg is None:
                await asyncio.sleep(0)
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("kafka_poll_error", error=str(msg.error()))
                continue

            cfg = topic_map.get(msg.topic())
            if not cfg:
                continue

            start = time.monotonic()

            # ── Deserialize ────────────────────────────────────────────────────
            ctx = SerializationContext(msg.topic(), MessageField.VALUE)
            try:
                event = cfg.deserializer(msg.value(), ctx)
            except SchemaRegistryError as exc:
                if exc.http_status_code == 404:
                    # Schema was deleted from SR — message permanently undeserializable.
                    # Commit offset (skip) so consumer doesn't loop forever.
                    # NEVER delete schemas from SR in production.
                    logger.critical(
                        "kafka_schema_deleted_from_sr",
                        topic=msg.topic(),
                        offset=msg.offset(),
                        partition=msg.partition(),
                        error=str(exc),
                    )
                    consumer.commit(message=msg, asynchronous=False)
                    continue
                # SR unavailable or other SR error — don't commit, retry on restart
                logger.critical(
                    "kafka_schema_registry_error",
                    topic=msg.topic(),
                    offset=msg.offset(),
                    partition=msg.partition(),
                    error=str(exc),
                )
                raise
            except Exception as exc:
                # Proto field mismatch or decode error = code bug.
                # Crash so it's obvious; run `make sync-proto` then redeploy.
                logger.critical(
                    "kafka_deserialization_failed",
                    topic=msg.topic(),
                    offset=msg.offset(),
                    partition=msg.partition(),
                    error=str(exc),
                )
                raise

            # ── Skip non-INSERT ops ────────────────────────────────────────────
            if cfg.skip_op(event):
                consumer.commit(message=msg, asynchronous=False)
                continue

            # ── Handle with retry → DLQ ───────────────────────────────────────
            kafka_events_consumed_total.labels(table=cfg.metric_table, operation="INSERT").inc()
            last_exc: Exception | None = None

            for attempt in range(1, settings.KAFKA_DLQ_MAX_RETRIES + 2):  # +2: first try + N retries
                try:
                    await cfg.handler(event)
                    consumer.commit(message=msg, asynchronous=False)
                    kafka_event_processing_duration.observe(time.monotonic() - start)
                    last_exc = None
                    break
                except Exception as exc:
                    last_exc = exc
                    if attempt <= settings.KAFKA_DLQ_MAX_RETRIES:
                        delay = 2 ** attempt  # 2s, 4s, 8s
                        logger.warning(
                            "kafka_handler_retry",
                            topic=msg.topic(),
                            offset=msg.offset(),
                            attempt=attempt,
                            retry_in=delay,
                            error=str(exc),
                        )
                        await asyncio.sleep(delay)

            if last_exc is not None:
                # All retries exhausted → DLQ + commit (don't block the partition)
                try:
                    _dlq.send(msg, last_exc, attempt=settings.KAFKA_DLQ_MAX_RETRIES + 1)
                    consumer.commit(message=msg, asynchronous=False)
                    logger.error(
                        "kafka_message_dlqed",
                        topic=msg.topic(),
                        dlq_topic=f"{msg.topic()}.dlq",
                        offset=msg.offset(),
                        partition=msg.partition(),
                        error=str(last_exc),
                        exc_info=True,
                    )
                except Exception as dlq_exc:
                    # DLQ publish failed — don't commit, operator intervention needed
                    logger.critical(
                        "kafka_dlq_publish_failed",
                        topic=msg.topic(),
                        offset=msg.offset(),
                        error=str(dlq_exc),
                    )

    except KeyboardInterrupt:
        pass
    finally:
        consumer.close()
        logger.info("kafka_consumer_stopped")


def build_inbox_deserializer() -> ProtobufDeserializer:
    from proto.generated.processing_inbox_pb2 import Value as ProtoEvent
    schema_registry = SchemaRegistryClient({"url": settings.KAFKA_SCHEMA_REGISTRY_URL})
    return ProtobufDeserializer(ProtoEvent, {"use.deprecated.format": False}, schema_registry)


def build_transactions_deserializer() -> ProtobufDeserializer:
    from proto.generated.transaction_staged_event_pb2 import TransactionStagedEvent as ProtoEvent
    schema_registry = SchemaRegistryClient({"url": settings.KAFKA_SCHEMA_REGISTRY_URL})
    return ProtobufDeserializer(ProtoEvent, {"use.deprecated.format": False}, schema_registry)
