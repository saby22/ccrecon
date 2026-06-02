from temporalio.client import Client, WorkflowIDReusePolicy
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


async def execute(inbox_id: str, source_type: str) -> bool:
    """Returns True if workflow was freshly started, False if already existed."""
    from app.temporal.workflows.ingestion import IngestionWorkflow
    client = await _get_client()
    try:
        await client.start_workflow(
            IngestionWorkflow.run,
            inbox_id,
            id=f"ingestion-{inbox_id}",
            task_queue=settings.TEMPORAL_TASK_QUEUE,
            id_reuse_policy=WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY,
        )
        logger.info("workflow_started", inbox_id=inbox_id, source_type=source_type)
        return True
    except WorkflowAlreadyStartedError:
        logger.info("workflow_already_exists", inbox_id=inbox_id)
        return False
