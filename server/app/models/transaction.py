import uuid
from datetime import date, datetime
from decimal import Decimal

import enum

from sqlalchemy import (
    Boolean, Date, DateTime, Enum, Float, ForeignKey,
    Index, Numeric, Text, UniqueConstraint, Uuid, func,
)
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base


class TransactionType(str, enum.Enum):
    debit = "debit"
    credit = "credit"
    refund = "refund"
    fee = "fee"
    interest = "interest"
    annual_fee = "annual_fee"
    reward_redemption = "reward_redemption"
    gst = "gst"
    emi = "emi"
    reversal = "reversal"


class TransactionSource(str, enum.Enum):
    sms = "sms"
    statement = "statement"
    email_alert = "email_alert"
    manual = "manual"


class ReconciliationStatus(str, enum.Enum):
    unmatched = "unmatched"
    matched = "matched"
    statement_only = "statement_only"
    sms_only = "sms_only"
    disputed = "disputed"
    orphaned = "orphaned"


class SplitType(str, enum.Enum):
    full = "full"
    shared = "shared"


class Transaction(Base):
    __tablename__ = "transactions"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    card_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("cards.id"))
    card_last4_raw: Mapped[str | None] = mapped_column(Text)
    bank_id_raw: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("banks.id"))
    amount: Mapped[Decimal] = mapped_column(Numeric(10, 2), nullable=False)
    merchant_raw: Mapped[str] = mapped_column(Text, nullable=False)
    merchant_clean: Mapped[str | None] = mapped_column(Text)
    category: Mapped[str | None] = mapped_column(Text)
    transaction_date: Mapped[date] = mapped_column(Date, nullable=False)
    transaction_type: Mapped[TransactionType] = mapped_column(
        Enum(TransactionType, name="transaction_type"), nullable=False
    )
    source: Mapped[TransactionSource] = mapped_column(
        Enum(TransactionSource, name="transaction_source"), nullable=False
    )
    owner_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("family_members.id"))
    split_type: Mapped[SplitType | None] = mapped_column(Enum(SplitType, name="split_type_enum"))
    reconciliation_status: Mapped[ReconciliationStatus] = mapped_column(
        Enum(ReconciliationStatus, name="reconciliation_status"),
        nullable=False,
        default=ReconciliationStatus.unmatched,
    )
    matched_transaction_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("transactions.id"))
    linked_transaction_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("transactions.id"))
    raw_text: Mapped[str] = mapped_column(Text, nullable=False)
    confidence_score: Mapped[float | None] = mapped_column(Float, default=1.0)
    needs_review: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    is_bank_charge: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    inbox_id: Mapped[uuid.UUID | None] = mapped_column(ForeignKey("processing_inbox.id"))
    notes: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    splits: Mapped[list["TransactionSplit"]] = relationship(back_populates="transaction", cascade="all, delete-orphan")

    __table_args__ = (
        Index("idx_txn_card_date", "card_id", "transaction_date"),
        Index("idx_txn_card_status_source", "card_id", "reconciliation_status", "source"),
        Index("idx_txn_needs_review", "needs_review", "card_id", postgresql_where="needs_review = true"),
        Index("idx_txn_orphaned", "card_last4_raw", "bank_id_raw", postgresql_where="card_id IS NULL"),
        Index("idx_txn_dedup_sms", "card_id", "amount", "transaction_date", "merchant_raw",
              unique=True, postgresql_where="source = 'sms'"),
        Index("idx_txn_dedup_statement", "card_id", "amount", "transaction_date", "merchant_raw",
              unique=True, postgresql_where="source = 'statement'"),
        Index("idx_txn_dedup_email_alert", "card_id", "amount", "transaction_date", "merchant_raw",
              unique=True, postgresql_where="source = 'email_alert'"),
    )


class TransactionSplit(Base):
    __tablename__ = "transaction_splits"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    transaction_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("transactions.id", ondelete="CASCADE"), nullable=False)
    family_member_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("family_members.id"), nullable=False)
    ratio: Mapped[Decimal] = mapped_column(Numeric(3, 2), nullable=False)
    amount: Mapped[Decimal] = mapped_column(Numeric(10, 2), nullable=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    transaction: Mapped[Transaction] = relationship(back_populates="splits")

    __table_args__ = (
        UniqueConstraint("transaction_id", "family_member_id"),
        Index("idx_splits_member", "family_member_id"),
    )
