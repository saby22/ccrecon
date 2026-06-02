import uuid
from datetime import datetime

from sqlalchemy import Boolean, DateTime, ForeignKey, Text, Uuid, func
from sqlalchemy.orm import Mapped, mapped_column, relationship

from app.models.base import Base


class Person(Base):
    """
    Anyone who can own or share a transaction — family, friends, colleagues.
    Renamed from FamilyMember to reflect broader use.
    """
    __tablename__ = "persons"

    id: Mapped[uuid.UUID] = mapped_column(Uuid, primary_key=True, default=uuid.uuid4)
    name: Mapped[str] = mapped_column(Text, nullable=False)
    relationship_type_id: Mapped[uuid.UUID] = mapped_column(
        ForeignKey("relationship_types.id"), nullable=False
    )
    is_active: Mapped[bool] = mapped_column(Boolean, nullable=False, default=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), server_default=func.now(), nullable=False)

    relationship_type: Mapped["RelationshipType"] = relationship()  # noqa: F821
