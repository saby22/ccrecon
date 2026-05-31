import uuid
from datetime import date
from decimal import Decimal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_db
from app.commands.summary_commands import SummaryCommands
from app.exceptions import NotFoundError
from app.queries.summary_queries import SummaryQueries

router = APIRouter(prefix="/api/summary", tags=["summary"])


class SummaryResponse(BaseModel):
    model_config = {"from_attributes": True}
    id: uuid.UUID
    card_id: uuid.UUID
    month: date
    total_billed: Decimal
    total_purchases: Decimal
    total_refunds: Decimal
    total_bank_charges: Decimal
    total_rewards: Decimal
    amount_self: Decimal
    amount_others: Decimal
    you_pay: Decimal
    status: str


@router.get("", response_model=list[SummaryResponse])
async def get_summaries(
    month: date = Query(...),
    session: AsyncSession = Depends(get_db),
) -> list[SummaryResponse]:
    from app.queries.card_queries import CardQueries
    from sqlalchemy import select
    from app.models.monthly_summary import MonthlySummary
    result = await session.execute(
        select(MonthlySummary).where(MonthlySummary.month == month)
    )
    summaries = result.scalars().all()
    return [SummaryResponse.model_validate(s) for s in summaries]


@router.post("/{card_id}/close", response_model=dict)
async def close_month(
    card_id: uuid.UUID,
    month: date = Query(...),
    force: bool = Query(default=False),
    session: AsyncSession = Depends(get_db),
) -> dict:
    async with session.begin():
        result = await SummaryCommands(session).close_month(card_id, month, force)
    return result.model_dump()


@router.post("/{card_id}/reopen", status_code=204)
async def reopen_month(
    card_id: uuid.UUID,
    month: date = Query(...),
    session: AsyncSession = Depends(get_db),
) -> None:
    try:
        async with session.begin():
            await SummaryCommands(session).reopen_month(card_id, month)
    except NotFoundError as exc:
        raise HTTPException(status_code=404, detail=exc.message)
