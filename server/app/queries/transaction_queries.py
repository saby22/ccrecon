import uuid
from datetime import date, timedelta
from decimal import Decimal

from sqlalchemy import and_, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.transaction import ReconciliationStatus, Transaction, TransactionSource


def _month_end(month: date) -> date:
    if month.month == 12:
        return date(month.year + 1, 1, 1)
    return date(month.year, month.month + 1, 1)


class TransactionQueries:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def by_card(
        self, card_id: uuid.UUID, month: date, status_filter: str | None = None
    ) -> list[Transaction]:
        q = select(Transaction).where(
            Transaction.card_id == card_id,
            Transaction.transaction_date >= month,
            Transaction.transaction_date < _month_end(month),
        )
        if status_filter:
            q = q.where(Transaction.reconciliation_status == status_filter)
        result = await self.session.execute(q)
        return list(result.scalars().all())

    async def unmatched_by_card(
        self, card_id: uuid.UUID, month: date, source: str | None = None
    ) -> list[Transaction]:
        conditions = [
            Transaction.card_id == card_id,
            Transaction.transaction_date >= month,
            Transaction.transaction_date < _month_end(month),
            Transaction.reconciliation_status.in_([
                ReconciliationStatus.unmatched,
                ReconciliationStatus.sms_only,
                ReconciliationStatus.statement_only,
            ]),
        ]
        if source == "alert":
            conditions.append(Transaction.source.in_([TransactionSource.sms, TransactionSource.email_alert]))
        elif source == "statement":
            conditions.append(Transaction.source == TransactionSource.statement)
        result = await self.session.execute(select(Transaction).where(and_(*conditions)))
        return list(result.scalars().all())

    async def orphaned(self, card_digits: str) -> list[Transaction]:
        from sqlalchemy import cast
        from sqlalchemy.dialects.postgresql import TEXT
        result = await self.session.execute(
            select(Transaction).where(
                Transaction.card_id.is_(None),
                Transaction.card_digits_raw == card_digits,
                cast(Transaction.reconciliation_status, TEXT) == "orphaned",
            )
        )
        return list(result.scalars().all())

    async def check_dedup(
        self,
        card_id: uuid.UUID | None,
        amount: Decimal,
        txn_date: date,
        merchant_raw: str,
        source: str,
    ) -> bool:
        q = select(Transaction.id).where(
            Transaction.amount == amount,
            Transaction.transaction_date == txn_date,
            Transaction.merchant_raw == merchant_raw,
            Transaction.source == source,
        )
        if card_id:
            q = q.where(Transaction.card_id == card_id)
        result = await self.session.execute(q.limit(1))
        return result.scalar_one_or_none() is not None

    async def check_cross_source(
        self, card_id: uuid.UUID, amount: Decimal, txn_date: date
    ) -> bool:
        result = await self.session.execute(
            select(Transaction.id).where(
                Transaction.card_id == card_id,
                Transaction.amount == amount,
                Transaction.transaction_date.between(
                    txn_date - timedelta(days=1), txn_date + timedelta(days=1)
                ),
                Transaction.source == TransactionSource.sms,
            ).limit(1)
        )
        return result.scalar_one_or_none() is not None

    async def cards_with_pending(self) -> list[tuple[uuid.UUID, str]]:
        """Returns (card_id, month_str) pairs that have unmatched/orphaned transactions."""
        result = await self.session.execute(
            select(
                Transaction.card_id,
                func.to_char(Transaction.transaction_date, "YYYY-MM-01").label("month_str"),
            )
            .where(
                Transaction.card_id.is_not(None),
                Transaction.reconciliation_status.in_([
                    ReconciliationStatus.unmatched,
                    ReconciliationStatus.sms_only,
                    ReconciliationStatus.statement_only,
                ]),
            )
            .distinct()
        )
        return [(row.card_id, row.month_str) for row in result.all()]

    async def needs_review_count(self, card_id: uuid.UUID, month: date) -> int:
        result = await self.session.execute(
            select(func.count()).where(
                Transaction.card_id == card_id,
                Transaction.transaction_date >= month,
                Transaction.transaction_date < _month_end(month),
                Transaction.needs_review.is_(True),
            )
        )
        return result.scalar_one()

    async def by_merchant_needs_review(
        self, card_id: uuid.UUID, merchant_clean: str, month: date, exclude_id: uuid.UUID | None = None
    ) -> list[Transaction]:
        q = select(Transaction).where(
            Transaction.card_id == card_id,
            Transaction.merchant_clean == merchant_clean,
            Transaction.transaction_date >= month,
            Transaction.transaction_date < _month_end(month),
            Transaction.needs_review.is_(True),
        )
        if exclude_id:
            q = q.where(Transaction.id != exclude_id)
        result = await self.session.execute(q)
        return list(result.scalars().all())

    async def refund_candidates(
        self, card_id: uuid.UUID, refund_amount: Decimal, refund_date: date
    ) -> list[Transaction]:
        from app.models.transaction import TransactionType
        result = await self.session.execute(
            select(Transaction).where(
                Transaction.card_id == card_id,
                Transaction.transaction_type == TransactionType.debit,
                Transaction.amount >= refund_amount,
                Transaction.transaction_date <= refund_date,
                Transaction.linked_transaction_id.is_(None),
            )
        )
        return list(result.scalars().all())
