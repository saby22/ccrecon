"""Ownership attribution activity — query → domain.evaluate_chain() → command."""

import uuid
from dataclasses import dataclass

from temporalio import activity

from app.commands.ownership_commands import OwnershipCommands, SplitEntry, UpdateOwnershipInput
from app.database import get_session
from app.domain.ownership import evaluate_chain
from app.observability.logging import logger
from app.observability.metrics import ownership_auto_assigned_total
from app.queries.card_queries import CardQueries
from app.queries.ownership_queries import OwnershipQueries
from app.queries.transaction_queries import TransactionQueries


@dataclass
class AttributionInput:
    transaction_id: str
    card_id: str
    merchant_clean: str | None
    is_bank_charge: bool
    linked_transaction_id: str | None
    amount: str
    transaction_date: str


@activity.defn
async def attribute_ownership(inp: AttributionInput) -> dict:
    """
    Query context → domain.evaluate_chain() → command.update_ownership().
    Returns {method, owner_id, split_type, needs_review}.
    """
    async with get_session() as session:
        async with session.begin():
            card = await CardQueries(session).by_id(uuid.UUID(inp.card_id))
            if not card:
                return {"method": "needs_review", "owner_id": None, "split_type": None, "needs_review": True}

            linked_purchase = None
            if inp.linked_transaction_id:
                result = await session.get(
                    __import__("app.models.transaction", fromlist=["Transaction"]).Transaction,
                    uuid.UUID(inp.linked_transaction_id),
                )
                linked_purchase = result

            rule = None
            if inp.merchant_clean:
                rule = await OwnershipQueries(session).get_rule(inp.merchant_clean)

            recurring_applied = False
            if rule and rule.is_recurring and inp.merchant_clean:
                from datetime import date
                txn_date = date.fromisoformat(inp.transaction_date)
                month = txn_date.replace(day=1)
                recurring_applied = await OwnershipQueries(session).check_recurring_applied(
                    uuid.UUID(inp.card_id), month, inp.merchant_clean
                )

            # Build a simple namespace object for evaluate_chain
            class TxnProxy:
                is_bank_charge = inp.is_bank_charge
                linked_transaction_id = uuid.UUID(inp.linked_transaction_id) if inp.linked_transaction_id else None
                from decimal import Decimal
                amount = Decimal(inp.amount)
                merchant_clean = inp.merchant_clean

            decision = evaluate_chain(TxnProxy(), card, linked_purchase, rule, recurring_applied)

            if not decision.needs_review and decision.owner_id:
                cmd = OwnershipCommands(session)
                await cmd.update_ownership(UpdateOwnershipInput(
                    transaction_id=uuid.UUID(inp.transaction_id),
                    owner_id=decision.owner_id,
                    split_type=decision.split_type or "full",
                ))
                if rule:
                    await cmd.increment_rule(rule.id)
                ownership_auto_assigned_total.labels(method=decision.method).inc()

            logger.info(
                "ownership_attributed",
                transaction_id=inp.transaction_id,
                method=decision.method,
                needs_review=decision.needs_review,
            )

            return {
                "method": decision.method,
                "owner_id": str(decision.owner_id) if decision.owner_id else None,
                "split_type": decision.split_type,
                "needs_review": decision.needs_review,
                "reason": decision.reason,
            }
