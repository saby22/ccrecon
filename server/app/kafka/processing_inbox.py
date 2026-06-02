from app.commands import start_ingestion_workflow
from app.observability.tracing import tracer
from proto.generated.processing_inbox_pb2 import Value as ProtoInboxEvent


async def handle(event: ProtoInboxEvent) -> None:
    with tracer.start_as_current_span("handle_inbox_event") as span:
        span.set_attribute("inbox_id", str(event.id))
        span.set_attribute("source_type", str(event.source_type))
        await start_ingestion_workflow.execute(event.id, event.source_type)
