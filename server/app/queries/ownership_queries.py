import uuid
from datetime import date

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.ownership_rule import OwnershipRule
from app.models.transaction import Transaction


class OwnershipQueries:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def get_rule(self, merchant_clean: str) -> OwnershipRule | None:
        # Exact match first, prefer confirmed + highest match_count
        result = await self.session.execute(
            select(OwnershipRule)
            .where(OwnershipRule.merchant_pattern.ilike(merchant_clean))
            .order_by(OwnershipRule.confirmed.desc(), OwnershipRule.match_count.desc())
            .limit(1)
        )
        return result.scalar_one_or_none()

    async def check_recurring_applied(
        self, card_id: uuid.UUID, month: date, merchant_clean: str
    ) -> bool:
        from app.queries.transaction_queries import _month_end
        result = await self.session.execute(
            select(Transaction.id).where(
                Transaction.card_id == card_id,
                Transaction.merchant_clean == merchant_clean,
                Transaction.transaction_date >= month,
                Transaction.transaction_date < _month_end(month),
                Transaction.reconciliation_status == "matched",
                Transaction.needs_review.is_(False),
            ).limit(1)
        )
        return result.scalar_one_or_none() is not None
