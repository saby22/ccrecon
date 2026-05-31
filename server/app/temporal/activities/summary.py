"""Summary computation activities."""

import uuid
from datetime import date

from temporalio import activity

from app.commands.summary_commands import SummaryCommands
from app.database import get_session
from app.domain.summary_math import compute_ownership_breakdown, compute_totals
from app.models.monthly_summary import SummaryStatus
from app.observability.logging import logger
from app.observability.metrics import summary_computations_total
from app.queries.summary_queries import SummaryQueries
from app.queries.transaction_queries import TransactionQueries


@activity.defn
async def check_month_status(card_id: str, month_str: str) -> str | None:
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        status = await SummaryQueries(session).month_status(uuid.UUID(card_id), m)
        return status


@activity.defn
async def aggregate_transactions(card_id: str, month_str: str) -> dict:
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        txns = await TransactionQueries(session).by_card(uuid.UUID(card_id), m)
        totals = compute_totals(txns)
        return {
            "total_purchases": str(totals.total_purchases),
            "total_refunds": str(totals.total_refunds),
            "total_bank_charges": str(totals.total_bank_charges),
            "total_rewards": str(totals.total_rewards),
            "total_billed": str(totals.total_billed),
        }


@activity.defn
async def compute_ownership_breakdown_activity(card_id: str, month_str: str, totals: dict) -> dict:
    m = date.fromisoformat(month_str)
    from decimal import Decimal
    async with get_session() as session:
        from app.queries.card_queries import CardQueries
        card = await CardQueries(session).by_id(uuid.UUID(card_id))
        txns = await TransactionQueries(session).by_card(uuid.UUID(card_id), m)

        # Build splits dict
        from app.models.transaction import TransactionSplit
        from sqlalchemy import select
        splits_map = {}
        for t in txns:
            result = await session.execute(
                select(TransactionSplit).where(TransactionSplit.transaction_id == t.id)
            )
            sp_list = result.scalars().all()
            if sp_list:
                splits_map[t.id] = [{"family_member_id": sp.family_member_id, "amount": sp.amount} for sp in sp_list]

        breakdown = compute_ownership_breakdown(
            txns, splits_map, card.owner_id,
            Decimal(totals["total_bank_charges"]),
            Decimal(totals["total_rewards"]),
        )
        return {
            "amount_self": str(breakdown.amount_self),
            "amount_others": str(breakdown.amount_others),
            "amount_shared_self_portion": str(breakdown.amount_shared_self_portion),
            "you_pay": str(breakdown.you_pay),
        }


@activity.defn
async def upsert_summary(card_id: str, month_str: str, totals: dict, ownership: dict) -> None:
    m = date.fromisoformat(month_str)
    from decimal import Decimal
    async with get_session() as session:
        async with session.begin():
            cmd = SummaryCommands(session)
            numeric_totals = {k: Decimal(v) for k, v in totals.items()}
            numeric_ownership = {k: Decimal(v) for k, v in ownership.items()}
            await cmd.upsert(uuid.UUID(card_id), m, numeric_totals, numeric_ownership)
            summary_computations_total.labels(trigger="workflow").inc()
            logger.info("summary_upserted", card_id=card_id, month=month_str)
