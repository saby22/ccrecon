import uuid

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_db
from app.commands.card_commands import CardCommands, CreateCardInput
from app.exceptions import NotFoundError
from app.queries.card_queries import CardQueries
from app.queries.transaction_queries import TransactionQueries

router = APIRouter(prefix="/api/cards", tags=["cards"])


class CardResponse(BaseModel):
    model_config = {"from_attributes": True}
    id: uuid.UUID
    card_name: str
    bank_id: uuid.UUID
    last4: str
    card_network: str
    billing_cycle_day: int
    payment_due_day: int
    owner_id: uuid.UUID
    card_color: str
    is_active: bool


class CreateCardResponse(BaseModel):
    card: CardResponse
    orphans_found: int
    orphan_preview: list[dict]


@router.get("", response_model=list[CardResponse])
async def list_cards(session: AsyncSession = Depends(get_db)) -> list[CardResponse]:
    cards = await CardQueries(session).all_active()
    return [CardResponse.model_validate(c) for c in cards]


@router.post("", response_model=CreateCardResponse, status_code=status.HTTP_201_CREATED)
async def create_card(
    data: CreateCardInput,
    session: AsyncSession = Depends(get_db),
) -> CreateCardResponse:
    async with session.begin():
        cmd = CardCommands(session)
        card = await cmd.create(data)
        # Check for orphans
        orphans = await TransactionQueries(session).orphaned(data.last4, data.bank_id)

    preview = [
        {"id": str(o.id), "amount": str(o.amount), "merchant": o.merchant_raw, "date": o.transaction_date.isoformat()}
        for o in orphans[:5]
    ]
    return CreateCardResponse(
        card=CardResponse.model_validate(card),
        orphans_found=len(orphans),
        orphan_preview=preview,
    )


@router.post("/{card_id}/link-orphans", status_code=status.HTTP_200_OK)
async def link_orphans(
    card_id: uuid.UUID,
    body: dict,
    session: AsyncSession = Depends(get_db),
) -> dict:
    orphan_ids = [uuid.UUID(i) for i in body.get("orphan_ids", [])]
    async with session.begin():
        await CardCommands(session).link_orphans(card_id, orphan_ids)
    return {"linked": len(orphan_ids)}
