import uuid
from datetime import datetime

from sqlalchemy import Boolean, CheckConstraint, DateTime, ForeignKey, Integer, Text, UniqueConstraint, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base


class Card(Base):
    __tablename__ = "cards"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    card_name: Mapped[str] = mapped_column(Text, nullable=False)
    bank_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("banks.id"), nullable=False)
    last4: Mapped[str] = mapped_column(Text, nullable=False)
    card_network: Mapped[str] = mapped_column(Text, nullable=False)
    billing_cycle_day: Mapped[int] = mapped_column(Integer, nullable=False)
    payment_due_day: Mapped[int] = mapped_column(Integer, nullable=False)
    owner_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("family_members.id"), nullable=False)
    card_color: Mapped[str] = mapped_column(Text, nullable=False, default="#2563EB")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    bank: Mapped["Bank"] = relationship()  # noqa: F821
    owner: Mapped["FamilyMember"] = relationship()  # noqa: F821

    __table_args__ = (
        CheckConstraint("billing_cycle_day BETWEEN 1 AND 31", name="ck_billing_cycle_day"),
        CheckConstraint("payment_due_day BETWEEN 1 AND 31", name="ck_payment_due_day"),
        UniqueConstraint("bank_id", "last4"),
    )
