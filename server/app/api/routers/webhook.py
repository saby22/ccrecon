"""POST /webhook/sms — save to processing_inbox, return 202."""

from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Header, HTTPException, status
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_db
from app.api.middleware.auth import verify_webhook_token
from app.commands.inbox_commands import InboxCommands, SaveRawSMSInput
from app.observability.logging import logger
from app.observability.metrics import sms_received_total

router = APIRouter(prefix="/webhook", tags=["webhook"])


class SMSWebhookRequest(BaseModel):
    sender: str
    body: str
    received_at: datetime
    device_id: str | None = None


class SMSWebhookResponse(BaseModel):
    status: str
    inbox_id: str


def _verify_timestamp(x_timestamp: str | None) -> None:
    if not x_timestamp:
        raise HTTPException(status_code=400, detail="Missing X-Timestamp header")
    try:
        ts = datetime.fromisoformat(x_timestamp)
        age = abs((datetime.now(timezone.utc) - ts).total_seconds())
        if age > 300:
            raise HTTPException(status_code=400, detail="Stale timestamp (>5 min)")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid X-Timestamp format")


@router.post("/sms", response_model=SMSWebhookResponse, status_code=status.HTTP_202_ACCEPTED)
async def receive_sms(
    body: SMSWebhookRequest,
    x_timestamp: str | None = Header(default=None, alias="X-Timestamp"),
    _auth: None = Depends(verify_webhook_token),
    session: AsyncSession = Depends(get_db),
) -> SMSWebhookResponse:
    _verify_timestamp(x_timestamp)

    async with session.begin():
        cmd = InboxCommands(session)
        inbox_id = await cmd.save_raw_sms(SaveRawSMSInput(
            sender=body.sender,
            body=body.body,
            received_at=body.received_at,
            device_id=body.device_id,
        ))

    sms_received_total.labels(status="accepted").inc()
    logger.info("sms_received", sender=body.sender, inbox_id=str(inbox_id))
    return SMSWebhookResponse(status="accepted", inbox_id=str(inbox_id))
