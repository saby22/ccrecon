import uuid

from sqlalchemy.ext.asyncio import AsyncSession

from app.models.processing_inbox import ProcessingInbox


class InboxQueries:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def get_message(self, inbox_id: uuid.UUID) -> ProcessingInbox | None:
        return await self.session.get(ProcessingInbox, inbox_id)
