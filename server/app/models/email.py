import uuid
from datetime import datetime
import enum

from sqlalchemy import DateTime, Enum, ForeignKey, Text, UniqueConstraint, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base


class EmailConfigType(str, enum.Enum):
    statement = "statement"
    transaction_alert = "transaction_alert"


class EmailConfig(Base):
    __tablename__ = "email_configs"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    card_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("cards.id"), nullable=False)
    config_type: Mapped[EmailConfigType] = mapped_column(Enum(EmailConfigType, name="email_config_type"), nullable=False)
    from_address: Mapped[str] = mapped_column(Text, nullable=False)
    subject_pattern: Mapped[str] = mapped_column(Text, nullable=False)
    gmail_label: Mapped[str | None] = mapped_column(Text)
    attachment_pattern: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    __table_args__ = (UniqueConstraint("card_id", "config_type"),)


class ProcessedEmail(Base):
    __tablename__ = "processed_emails"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    message_id: Mapped[str] = mapped_column(Text, nullable=False, unique=True)
    email_config_id: Mapped[uuid.UUID] = mapped_column(ForeignKey("email_configs.id"), nullable=False)
    processed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)
