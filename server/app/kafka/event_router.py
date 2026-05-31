import logging

from temporalio.client import Client

from app.config import settings
from app.observability.logging import logger
from app.observability.tracing import tracer

_temporal_client: Client | None = None


async def _get_client() -> Client:
    global _temporal_client
    if _temporal_client is None:
        _temporal_client = await Client.connect(settings.TEMPORAL_ADDRESS)
    return _temporal_client


async def route_event(event: dict) -> None:
    """Route CDC event from processing_inbox to the appropriate Temporal workflow."""
    # ExtractNewRecordState SMT flattens row fields to top level
    inbox_id = event.get("id")
    source_type = event.get("source_type")

    with tracer.start_as_current_span("route_cdc_event") as span:
        span.set_attribute("inbox_id", str(inbox_id))
        span.set_attribute("source_type", str(source_type))

        client = await _get_client()

        if source_type == "sms":
            from app.temporal.workflows.sms_ingestion import SMSIngestionWorkflow
            await client.start_workflow(
                SMSIngestionWorkflow.run,
                inbox_id,
                id=f"sms-{inbox_id}",
                task_queue=settings.TEMPORAL_TASK_QUEUE,
            )
        elif source_type == "email_alert":
            from app.temporal.workflows.email_alert_ingestion import EmailAlertIngestionWorkflow
            await client.start_workflow(
                EmailAlertIngestionWorkflow.run,
                inbox_id,
                id=f"email-{inbox_id}",
                task_queue=settings.TEMPORAL_TASK_QUEUE,
            )
        else:
            logger.warning("Unknown source_type in CDC event", source_type=source_type, inbox_id=inbox_id)
            return

        logger.info("workflow_started", inbox_id=inbox_id, source_type=source_type)
