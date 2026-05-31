import uuid
from datetime import date
from decimal import Decimal

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies import get_db
from app.commands.ownership_commands import OwnershipCommands, SplitEntry, UpdateOwnershipInput
from app.commands.transaction_commands import TransactionCommands
from app.exceptions import AppError, ConflictError, MonthLockedError, NotFoundError, ValidationError
from app.queries.summary_queries import SummaryQueries
from app.queries.transaction_queries import TransactionQueries

router = APIRouter(prefix="/api/transactions", tags=["transactions"])


class TransactionResponse(BaseModel):
    model_config = {"from_attributes": True}
    id: uuid.UUID
    card_id: uuid.UUID | None
    amount: Decimal
    merchant_raw: str
    merchant_clean: str | None
    transaction_date: date
    transaction_type: str
    source: str
    owner_id: uuid.UUID | None
    split_type: str | None
    reconciliation_status: str
    needs_review: bool
    is_bank_charge: bool


class OwnerUpdateRequest(BaseModel):
    owner_id: uuid.UUID
    split_type: str = "full"
    splits: list[SplitEntry] | None = None


class ReconcileRequest(BaseModel):
    action: str  # match | unmatch | dispute | resolve_valid | resolve_reversed | mark_recurring
    match_with: uuid.UUID | None = None
    notes: str | None = None


async def _assert_not_closed(session: AsyncSession, card_id: uuid.UUID | None, txn_date: date) -> None:
    if not card_id:
        return
    month = txn_date.replace(day=1)
    status = await SummaryQueries(session).month_status(card_id, month)
    if status == "complete":
        raise MonthLockedError(f"Month {month} is closed")


@router.get("", response_model=list[TransactionResponse])
async def list_transactions(
    card_id: uuid.UUID,
    month: date,
    status_filter: str | None = None,
    session: AsyncSession = Depends(get_db),
) -> list[TransactionResponse]:
    txns = await TransactionQueries(session).by_card(card_id, month, status_filter)
    return [TransactionResponse.model_validate(t) for t in txns]


@router.put("/{txn_id}/owner", response_model=dict)
async def update_owner(
    txn_id: uuid.UUID,
    body: OwnerUpdateRequest,
    session: AsyncSession = Depends(get_db),
) -> dict:
    async with session.begin():
        txn = await session.get(__import__("app.models.transaction", fromlist=["Transaction"]).Transaction, txn_id)
        if not txn:
            raise HTTPException(status_code=404, detail="Transaction not found")
        await _assert_not_closed(session, txn.card_id, txn.transaction_date)

        cmd = OwnershipCommands(session)
        await cmd.update_ownership(UpdateOwnershipInput(
            transaction_id=txn_id, owner_id=body.owner_id,
            split_type=body.split_type, splits=body.splits,
        ))
        if txn.merchant_clean:
            await cmd.save_rule(txn.merchant_clean, body.owner_id, body.split_type, body.splits)

        # Propagate to same merchant + trigger summary
        propagated = 0
        if txn.card_id and txn.merchant_clean:
            month = txn.transaction_date.replace(day=1)
            others = await TransactionQueries(session).by_merchant_needs_review(
                txn.card_id, txn.merchant_clean, month, exclude_id=txn_id,
            )
            for o in others:
                await cmd.update_ownership(UpdateOwnershipInput(
                    transaction_id=o.id, owner_id=body.owner_id, split_type=body.split_type,
                ))
                propagated += 1

    return {"applied": True, "propagated_count": propagated}


@router.put("/{txn_id}/reconcile", status_code=status.HTTP_204_NO_CONTENT)
async def reconcile_action(
    txn_id: uuid.UUID,
    body: ReconcileRequest,
    session: AsyncSession = Depends(get_db),
) -> None:
    async with session.begin():
        from app.models.transaction import Transaction
        txn = await session.get(Transaction, txn_id)
        if not txn:
            raise HTTPException(status_code=404, detail="Transaction not found")
        await _assert_not_closed(session, txn.card_id, txn.transaction_date)

        cmd = TransactionCommands(session)

        if body.action == "match":
            if not body.match_with:
                raise HTTPException(status_code=400, detail="match_with required for match action")
            other = await session.get(Transaction, body.match_with)
            if not other:
                raise HTTPException(status_code=404, detail="match_with transaction not found")
            if txn.card_id != other.card_id:
                raise HTTPException(status_code=400, detail="Transactions belong to different cards")
            if txn.matched_transaction_id or other.matched_transaction_id:
                raise HTTPException(status_code=409, detail="One or both transactions already matched")
            from app.commands.transaction_commands import MatchInput
            await cmd.match(MatchInput(statement_id=txn_id, alert_id=body.match_with, confidence=1.0))

        elif body.action == "unmatch":
            if not txn.matched_transaction_id:
                raise HTTPException(status_code=400, detail="Transaction is not matched")
            await cmd.unmatch(txn_id)

        elif body.action == "dispute":
            await cmd.dispute(txn_id, notes=body.notes)

        elif body.action == "resolve_valid":
            from app.models.transaction import ReconciliationStatus
            txn.reconciliation_status = ReconciliationStatus.matched
            txn.needs_review = False

        elif body.action == "resolve_reversed":
            from app.models.transaction import TransactionType, ReconciliationStatus
            txn.transaction_type = TransactionType.reversal
            txn.reconciliation_status = ReconciliationStatus.matched
            txn.needs_review = False

        elif body.action == "mark_recurring":
            await cmd.mark_recurring(txn_id)

        else:
            raise HTTPException(status_code=400, detail=f"Unknown action: {body.action}")
