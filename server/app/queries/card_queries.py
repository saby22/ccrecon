import uuid

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.card import Card


class CardQueries:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def by_last4(self, bank_id: uuid.UUID, last4: str) -> Card | None:
        result = await self.session.execute(
            select(Card).where(Card.bank_id == bank_id, Card.last4 == last4, Card.is_active.is_(True))
        )
        return result.scalar_one_or_none()

    async def by_id(self, card_id: uuid.UUID) -> Card | None:
        return await self.session.get(Card, card_id)

    async def all_active(self) -> list[Card]:
        result = await self.session.execute(select(Card).where(Card.is_active.is_(True)))
        return list(result.scalars().all())

    async def with_summaries(self, card_id: uuid.UUID) -> Card | None:
        return await self.session.get(Card, card_id)
