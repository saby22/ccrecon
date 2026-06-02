import uuid
from datetime import datetime

from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.processing_inbox import ProcessingInbox


class SaveRawSMSInput(BaseModel):
    sender: str
    body: str
    received_at: datetime
    device_id: str | None = None
    source_type: str = "sms"


class InboxCommands:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def save_raw_sms(self, input: SaveRawSMSInput) -> uuid.UUID:
        row = ProcessingInbox(
            source_type=input.source_type,
            sender=input.sender,
            body=input.body,
            received_at=input.received_at,
            device_id=input.device_id,
            status="received",
        )
        self.session.add(row)
        await self.session.flush()
        return row.id

    async def save_raw_email_alert(self, from_address: str, body: str, received_at: datetime) -> uuid.UUID:
        row = ProcessingInbox(
            source_type="email_alert",
            sender=from_address,
            body=body,
            received_at=received_at,
            status="received",
        )
        self.session.add(row)
        await self.session.flush()
        return row.id

    async def update_inbox_status(
        self, inbox_id: uuid.UUID, status: str, workflow_id: str | None = None, error: str | None = None
    ) -> None:
        row = await self.session.get(ProcessingInbox, inbox_id)
        if row:
            row.status = status
            if workflow_id:
                row.workflow_id = workflow_id
            if error:
                row.error_message = error
