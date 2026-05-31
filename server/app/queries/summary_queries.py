import uuid
from datetime import date

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.monthly_summary import MonthlySummary, SummaryStatus


class SummaryQueries:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def monthly_summary(self, card_id: uuid.UUID, month: date) -> MonthlySummary | None:
        result = await self.session.execute(
            select(MonthlySummary).where(
                MonthlySummary.card_id == card_id,
                MonthlySummary.month == month,
            )
        )
        return result.scalar_one_or_none()

    async def month_status(self, card_id: uuid.UUID, month: date) -> str | None:
        summary = await self.monthly_summary(card_id, month)
        return summary.status.value if summary else None
