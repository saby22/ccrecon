import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal

from pydantic import BaseModel
from sqlalchemy import delete, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.transaction import ReconciliationStatus, Transaction, TransactionSplit

DEDUP_WINDOW_SECONDS = 30


class CreateTransactionInput(BaseModel):
    card_id: uuid.UUID | None
    card_digits_raw: str | None = None
    owner_id: uuid.UUID | None = None
    amount: Decimal
    merchant_raw: str
    merchant_clean: str | None = None
    category: str | None = None
    transaction_date: date
    transaction_type: str
    source: str
    raw_text: str
    confidence_score: float = 1.0
    needs_review: bool = False
    is_bank_charge: bool = False
    inbox_id: uuid.UUID | None = None
    notes: str | None = None


class CreateTransactionResult(BaseModel):
    transaction_id: uuid.UUID | None
    was_duplicate: bool


class MatchInput(BaseModel):
    statement_id: uuid.UUID
    alert_id: uuid.UUID
    confidence: float


class SplitEntry(BaseModel):
    family_member_id: uuid.UUID
    ratio: Decimal


class TransactionCommands:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create(self, input: CreateTransactionInput) -> CreateTransactionResult:
        # Time-window dedup: same card+amount+merchant+source inserted within 30s
        # = webhook retry or phone resend. Different inbox_id so the unique index
        # won't catch it — we need to catch it here.
        if input.card_id and input.inbox_id:
            from sqlalchemy import cast
            from sqlalchemy.dialects.postgresql import TEXT
            window_start = datetime.now(timezone.utc) - timedelta(seconds=DEDUP_WINDOW_SECONDS)
            existing = await self.session.execute(
                select(Transaction).where(
                    Transaction.card_id == input.card_id,
                    Transaction.amount == input.amount,
                    Transaction.merchant_raw == input.merchant_raw,
                    cast(Transaction.source, TEXT) == input.source,
                    Transaction.inbox_id != input.inbox_id,
                    Transaction.created_at >= window_start,
                ).limit(1)
            )
            if existing.scalar_one_or_none():
                return CreateTransactionResult(transaction_id=None, was_duplicate=True)

        reconciliation_status = "orphaned" if input.card_id is None else "unmatched"
        txn = Transaction(
            card_id=input.card_id,
            card_digits_raw=input.card_digits_raw,
            owner_id=input.owner_id,
            amount=input.amount,
            merchant_raw=input.merchant_raw,
            merchant_clean=input.merchant_clean,
            category=input.category,
            transaction_date=input.transaction_date,
            transaction_type=input.transaction_type,
            source=input.source,
            raw_text=input.raw_text,
            confidence_score=input.confidence_score,
            needs_review=input.needs_review,
            is_bank_charge=input.is_bank_charge,
            inbox_id=input.inbox_id,
            notes=input.notes,
            reconciliation_status=reconciliation_status,
        )
        self.session.add(txn)
        try:
            await self.session.flush()
        except IntegrityError:
            await self.session.rollback()
            return CreateTransactionResult(transaction_id=None, was_duplicate=True)
        return CreateTransactionResult(transaction_id=txn.id, was_duplicate=False)

    async def match(self, input: MatchInput) -> None:
        stmt_txn = await self.session.get(Transaction, input.statement_id)
        alert_txn = await self.session.get(Transaction, input.alert_id)
        if not stmt_txn or not alert_txn:
            return
        stmt_txn.matched_transaction_id = input.alert_id
        alert_txn.matched_transaction_id = input.statement_id
        stmt_txn.reconciliation_status = ReconciliationStatus.matched
        alert_txn.reconciliation_status = ReconciliationStatus.matched
        stmt_txn.confidence_score = input.confidence
        alert_txn.confidence_score = input.confidence

    async def unmatch(self, transaction_id: uuid.UUID) -> None:
        txn = await self.session.get(Transaction, transaction_id)
        if not txn or not txn.matched_transaction_id:
            return
        other = await self.session.get(Transaction, txn.matched_transaction_id)
        txn.matched_transaction_id = None
        if other:
            other.matched_transaction_id = None
        txn.reconciliation_status = (
            ReconciliationStatus.statement_only if txn.source.value == "statement" else ReconciliationStatus.sms_only
        )
        if other:
            other.reconciliation_status = (
                ReconciliationStatus.statement_only if other.source.value == "statement" else ReconciliationStatus.sms_only
            )

    async def dispute(self, transaction_id: uuid.UUID, notes: str | None = None) -> None:
        txn = await self.session.get(Transaction, transaction_id)
        if txn:
            txn.reconciliation_status = ReconciliationStatus.disputed
            txn.needs_review = True
            if notes:
                txn.notes = notes

    async def mark_recurring(self, transaction_id: uuid.UUID) -> None:
        txn = await self.session.get(Transaction, transaction_id)
        if txn:
            txn.reconciliation_status = ReconciliationStatus.matched

    async def link_refund(self, refund_id: uuid.UUID, purchase_id: uuid.UUID) -> None:
        refund = await self.session.get(Transaction, refund_id)
        if refund:
            refund.linked_transaction_id = purchase_id

    async def set_needs_review(self, transaction_id: uuid.UUID, needs_review: bool) -> None:
        txn = await self.session.get(Transaction, transaction_id)
        if txn:
            txn.needs_review = needs_review

    async def bulk_set_status(self, ids: list[uuid.UUID], status: ReconciliationStatus) -> None:
        from sqlalchemy import update
        await self.session.execute(
            update(Transaction).where(Transaction.id.in_(ids)).values(reconciliation_status=status)
        )
