import uuid
from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, Index, Text, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base


class Bank(Base):
    __tablename__ = "banks"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    short_name: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    statement_format: Mapped[str | None] = mapped_column(Text)
    alert_from_email: Mapped[str | None] = mapped_column(Text)
    statement_from_email: Mapped[str | None] = mapped_column(Text)
    statement_subject_pattern: Mapped[str | None] = mapped_column(Text)
    statement_password_pattern: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), onupdate=func.now(), nullable=False)

    sender_ids: Mapped[list["BankSenderId"]] = relationship(back_populates="bank")


class BankSenderId(Base):
    __tablename__ = "bank_sender_ids"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    bank_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("banks.id"), nullable=False)
    sender_id: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    auto_learned: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    bank: Mapped[Bank] = relationship(back_populates="sender_ids")

    __table_args__ = (
        Index("idx_bank_sender_active", "sender_id", postgresql_where="is_active = true"),
    )
