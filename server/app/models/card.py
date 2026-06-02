import enum
import uuid
from datetime import datetime

from sqlalchemy import Boolean, CheckConstraint, DateTime, Enum, ForeignKey, Integer, Text, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base


class CardNetwork(str, enum.Enum):
    visa = "visa"
    mastercard = "mastercard"
    amex = "amex"
    rupay = "rupay"
    diners = "diners"
    maestro = "maestro"


class Card(Base):
    __tablename__ = "cards"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    card_name: Mapped[str] = mapped_column(Text, nullable=False)
    # last_digits stores 4 or 6 digits — check constraint enforces length
    last_digits: Mapped[str] = mapped_column(Text, nullable=False)
    alias: Mapped[str | None] = mapped_column(Text, nullable=True)
    card_network: Mapped[CardNetwork] = mapped_column(
        Enum(CardNetwork, name="card_network"), nullable=False
    )
    billing_cycle_day: Mapped[int] = mapped_column(Integer, nullable=False)
    payment_due_day: Mapped[int] = mapped_column(Integer, nullable=False)
    owner_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("persons.id"), nullable=False)
    card_color: Mapped[str] = mapped_column(Text, nullable=False, default="#2563EB")
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    owner: Mapped["Person"] = relationship()  # noqa: F821

    __table_args__ = (
        CheckConstraint("billing_cycle_day BETWEEN 1 AND 31", name="ck_billing_cycle_day"),
        CheckConstraint("payment_due_day BETWEEN 1 AND 31", name="ck_payment_due_day"),
        CheckConstraint("LENGTH(last_digits) IN (4, 6)", name="ck_last_digits_length"),
        CheckConstraint("last_digits ~ '^[0-9]+$'", name="ck_last_digits_numeric"),
    )
