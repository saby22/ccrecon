import uuid

from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.card import Card
from app.models.transaction import ReconciliationStatus, Transaction


class CreateCardInput(BaseModel):
    card_name: str
    last_digits: str = Field(min_length=4, max_length=6)
    alias: str | None = None
    card_network: str
    billing_cycle_day: int = Field(ge=1, le=31)
    payment_due_day: int = Field(ge=1, le=31)
    owner_id: uuid.UUID
    card_color: str = "#2563EB"


class CardCommands:
    def __init__(self, session: AsyncSession) -> None:
        self.session = session

    async def create(self, input: CreateCardInput) -> Card:
        card = Card(**input.model_dump())
        self.session.add(card)
        await self.session.flush()
        return card

    async def update_payment_due_day(self, card_id: uuid.UUID, day: int) -> None:
        card = await self.session.get(Card, card_id)
        if card and card.payment_due_day != day:
            card.payment_due_day = day

    async def link_orphans(self, card_id: uuid.UUID, orphan_ids: list[uuid.UUID]) -> None:
        for oid in orphan_ids:
            txn = await self.session.get(Transaction, oid)
            if txn:
                txn.card_id = card_id
                txn.reconciliation_status = ReconciliationStatus.unmatched
