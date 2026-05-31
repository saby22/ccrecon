import uuid
from datetime import date, datetime, timezone
from decimal import Decimal

from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.exceptions import MonthLockedError, NotFoundError
from app.models.monthly_summary import MonthlySummary, SummaryStatus
from app.models.statement_import import StatementImport


class CloseMonthResult(BaseModel):
    closed: bool
    unreviewed_count: int
    warning: str | None = None


class SummaryCommands:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def upsert(self, card_id: uuid.UUID, month: date, totals: dict, ownership: dict | None = None) -> MonthlySummary:
        from sqlalchemy import select
        result = await self.session.execute(
            select(MonthlySummary).where(MonthlySummary.card_id == card_id, MonthlySummary.month == month)
        )
        summary = result.scalar_one_or_none()
        if not summary:
            summary = MonthlySummary(card_id=card_id, month=month)
            self.session.add(summary)

        for key, val in totals.items():
            setattr(summary, key, val)
        if ownership:
            for key, val in ownership.items():
                setattr(summary, key, val)
        summary.last_computed_at = datetime.now(timezone.utc)
        await self.session.flush()
        return summary

    async def close_month(self, card_id: uuid.UUID, month: date, force: bool = False) -> CloseMonthResult:
        from sqlalchemy import select
        from app.models.transaction import Transaction
        # Check unreviewed
        from sqlalchemy import func
        result = await self.session.execute(
            select(func.count()).where(
                Transaction.card_id == card_id,
                Transaction.transaction_date >= month,
                Transaction.transaction_date < date(month.year + (month.month // 12), (month.month % 12) + 1, 1),
                Transaction.needs_review.is_(True),
            )
        )
        unreviewed = result.scalar_one()

        if unreviewed > 0 and not force:
            return CloseMonthResult(
                closed=False,
                unreviewed_count=unreviewed,
                warning=f"{unreviewed} transactions still need review",
            )

        result2 = await self.session.execute(
            select(MonthlySummary).where(MonthlySummary.card_id == card_id, MonthlySummary.month == month)
        )
        summary = result2.scalar_one_or_none()
        if not summary:
            summary = MonthlySummary(card_id=card_id, month=month)
            self.session.add(summary)

        summary.status = SummaryStatus.complete
        summary.completed_at = datetime.now(timezone.utc)
        await self.session.flush()
        return CloseMonthResult(closed=True, unreviewed_count=unreviewed)

    async def reopen_month(self, card_id: uuid.UUID, month: date) -> None:
        from sqlalchemy import select
        result = await self.session.execute(
            select(MonthlySummary).where(MonthlySummary.card_id == card_id, MonthlySummary.month == month)
        )
        summary = result.scalar_one_or_none()
        if not summary:
            raise NotFoundError(f"No summary for card {card_id} month {month}")
        summary.status = SummaryStatus.draft
        summary.completed_at = None
        await self.session.flush()

    async def save_statement_import(
        self, card_id: uuid.UUID, month: date, metadata: dict, file_path: str | None = None
    ) -> StatementImport:
        from sqlalchemy import select
        result = await self.session.execute(
            select(StatementImport).where(StatementImport.card_id == card_id, StatementImport.month == month)
        )
        si = result.scalar_one_or_none()
        if not si:
            si = StatementImport(card_id=card_id, month=month)
            self.session.add(si)
        for key, val in metadata.items():
            setattr(si, key, val)
        if file_path:
            si.file_path = file_path
        await self.session.flush()
        return si
