from app.commands import start_reconciliation_workflow
from app.observability.tracing import tracer
from proto.generated.transaction_staged_event_pb2 import TransactionStagedEvent as ProtoEvent


async def handle(event: ProtoEvent) -> None:
    # Orphaned transactions (no card_id) skip reconciliation — nothing to match against
    if not event.HasField("card_id"):
        return

    # Derive month string from transaction_date (YYYY-MM-DD → YYYY-MM-01)
    month_str = event.transaction_date[:7] + "-01"

    with tracer.start_as_current_span("handle_transaction_staged") as span:
        span.set_attribute("transaction_id", str(event.id))
        span.set_attribute("card_id", str(event.card_id))
        span.set_attribute("month_str", month_str)
        await start_reconciliation_workflow.execute(event.card_id, month_str)
