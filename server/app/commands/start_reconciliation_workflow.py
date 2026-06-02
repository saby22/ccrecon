from temporalio.client import Client
from temporalio.exceptions import WorkflowAlreadyStartedError

from app.config import settings
from app.observability.logging import logger

_temporal_client: Client | None = None


async def _get_client() -> Client:
    global _temporal_client
    if _temporal_client is None:
        _temporal_client = await Client.connect(
            settings.TEMPORAL_ADDRESS,
            namespace=settings.TEMPORAL_NAMESPACE,
        )
    return _temporal_client


async def execute(card_id: str, month_str: str) -> None:
    from app.temporal.workflows.reconciliation import ReconciliationWorkflow
    client = await _get_client()
    workflow_id = f"recon-{card_id}-{month_str}"
    try:
        await client.start_workflow(
            ReconciliationWorkflow.run,
            args=[card_id, month_str, "cdc"],
            id=workflow_id,
            task_queue=settings.TEMPORAL_TASK_QUEUE,
        )
        logger.info("reconciliation_workflow_started", card_id=card_id, month_str=month_str)
    except WorkflowAlreadyStartedError:
        # Already running for this card+month — let it finish
        logger.debug("reconciliation_already_running", card_id=card_id, month_str=month_str)
