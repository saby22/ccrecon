import uuid
from datetime import date

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_db
from app.config import settings

router = APIRouter(prefix="/api/reconcile", tags=["reconciliation"])


@router.post("/{card_id}", status_code=202)
async def trigger_reconciliation(
    card_id: uuid.UUID,
    month: date = Query(...),
    session: AsyncSession = Depends(get_db),
) -> dict:
    """Start ReconciliationWorkflow for card+month via Temporal."""
    from temporalio.client import Client
    client = await Client.connect(settings.TEMPORAL_ADDRESS)
    from app.temporal.workflows.reconciliation import ReconciliationWorkflow
    wf = await client.start_workflow(
        ReconciliationWorkflow.run,
        str(card_id), month.isoformat(), "manual",
        id=f"reconcile-{card_id}-{month}",
        task_queue=settings.TEMPORAL_TASK_QUEUE,
    )
    return {"workflow_id": wf.id, "status": "started"}
