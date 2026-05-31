import uuid
from datetime import datetime
from decimal import Decimal

from sqlalchemy import Boolean, DateTime, Enum, ForeignKey, Integer, Numeric, Text, UniqueConstraint, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base
from app.models.transaction import SplitType


class OwnershipRule(Base):
    __tablename__ = "ownership_rules"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    merchant_pattern: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    default_owner_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("family_members.id"), nullable=False)
    default_split_type: Mapped[SplitType] = mapped_column(
        Enum(SplitType, name="split_type_enum", create_type=False), nullable=False, default=SplitType.full
    )
    is_recurring: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    expected_amount: Mapped[Decimal | None] = mapped_column(Numeric(10, 2))
    amount_tolerance: Mapped[Decimal | None] = mapped_column(Numeric(3, 2), default=Decimal("0.10"))
    match_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    confirmed: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    rule_splits: Mapped[list["OwnershipRuleSplit"]] = relationship(back_populates="rule", cascade="all, delete-orphan")


class OwnershipRuleSplit(Base):
    __tablename__ = "ownership_rule_splits"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    rule_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("ownership_rules.id", ondelete="CASCADE"), nullable=False)
    family_member_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("family_members.id"), nullable=False)
    ratio: Mapped[Decimal] = mapped_column(Numeric(3, 2), nullable=False)

    rule: Mapped[OwnershipRule] = relationship(back_populates="rule_splits")

    __table_args__ = (UniqueConstraint("rule_id", "family_member_id"),)
