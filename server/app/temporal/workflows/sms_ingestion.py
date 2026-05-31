"""
Workflow 1: SMSIngestionWorkflow
9 activities in order per the plan.
"""

import uuid
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.config import settings  # noqa: F401 — needed for passthrough
    from app.temporal.activities.normalization import normalize_merchant
    from app.temporal.activities.ownership import AttributionInput, attribute_ownership
    from app.temporal.activities.parsing import (
        load_raw_message,
        parse_sms_activity,
        run_keyword_filter,
    )


@workflow.defn
class SMSIngestionWorkflow:
    @workflow.run
    async def run(self, inbox_id: str) -> str:
        # 1. Load raw message
        msg = await workflow.execute_activity(
            load_raw_message, inbox_id,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )

        # 2. Keyword filter
        is_txn = await workflow.execute_activity(
            run_keyword_filter, msg.body,
            start_to_close_timeout=timedelta(seconds=5),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
        if not is_txn:
            await _update_inbox(inbox_id, "filtered")
            return "filtered"

        # 3. Parse with LLM — bank lookup happens inside activity
        bank_name = await _get_bank_name(inbox_id, msg.sender)
        parsed = await workflow.execute_activity(
            parse_sms_activity, msg.body, bank_name,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=2),
                                     backoff_coefficient=2.0),
        )
        if not parsed:
            await _update_inbox(inbox_id, "filtered")
            return "filtered"

        # 4. Card lookup
        card_id, bank_id = await _lookup_card(parsed["card_last4"], bank_name, inbox_id)

        # 5. Dedup check
        is_dup = await _check_dedup(card_id, parsed, "sms")
        if is_dup:
            await _update_inbox(inbox_id, "completed")
            return "duplicate"

        # 6. Merchant normalize
        merchant = await workflow.execute_activity(
            normalize_merchant, parsed["merchant_name"],
            start_to_close_timeout=timedelta(seconds=15),
            retry_policy=RetryPolicy(maximum_attempts=2),
        )

        # 7-8. Save transaction + attribute ownership
        txn_id = await _save_transaction(parsed, merchant, card_id, bank_id, inbox_id)
        if card_id and txn_id:
            await workflow.execute_activity(
                attribute_ownership,
                AttributionInput(
                    transaction_id=txn_id,
                    card_id=card_id,
                    merchant_clean=merchant.get("merchant_clean"),
                    is_bank_charge=False,
                    linked_transaction_id=None,
                    amount=str(parsed["amount"]),
                    transaction_date=parsed["transaction_date"],
                ),
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(maximum_attempts=1),
            )

        # 9. Auto-learn sender ID
        await _auto_learn_sender(msg.sender, bank_id, inbox_id)

        await _update_inbox(inbox_id, "completed")
        return "processed"


# ── Internal helpers (local activities or direct DB calls encapsulated as functions) ──

async def _update_inbox(inbox_id: str, status: str) -> None:
    """Best-effort status update — not retried."""
    from app.database import get_session
    from app.commands.inbox_commands import InboxCommands
    async with get_session() as session:
        async with session.begin():
            await InboxCommands(session).update_inbox_status(uuid.UUID(inbox_id), status)


async def _get_bank_name(inbox_id: str, sender: str) -> str:
    from app.database import get_session
    from app.queries.merchant_queries import MerchantQueries
    async with get_session() as session:
        bank = await MerchantQueries(session).lookup_bank_by_sender(sender)
        return bank.name if bank else "Unknown"


async def _lookup_card(last4: str, bank_name: str, inbox_id: str) -> tuple[str | None, str | None]:
    from app.database import get_session
    from app.queries.merchant_queries import MerchantQueries
    from app.queries.card_queries import CardQueries
    async with get_session() as session:
        bank = await MerchantQueries(session).lookup_bank_by_sender(bank_name)
        if not bank:
            return None, None
        card = await CardQueries(session).by_last4(bank.id, last4)
        return (str(card.id) if card else None), str(bank.id)


async def _check_dedup(card_id: str | None, parsed: dict, source: str) -> bool:
    if not card_id:
        return False
    from app.database import get_session
    from app.queries.transaction_queries import TransactionQueries
    from decimal import Decimal
    from datetime import date
    async with get_session() as session:
        return await TransactionQueries(session).check_dedup(
            uuid.UUID(card_id),
            Decimal(str(parsed["amount"])),
            date.fromisoformat(parsed["transaction_date"]),
            parsed["merchant_name"],
            source,
        )


async def _save_transaction(parsed: dict, merchant: dict, card_id: str | None, bank_id: str | None, inbox_id: str) -> str | None:
    from app.database import get_session
    from app.commands.transaction_commands import CreateTransactionInput, TransactionCommands
    from decimal import Decimal
    from datetime import date
    async with get_session() as session:
        async with session.begin():
            cmd = TransactionCommands(session)
            result = await cmd.create(CreateTransactionInput(
                card_id=uuid.UUID(card_id) if card_id else None,
                bank_id_raw=uuid.UUID(bank_id) if (not card_id and bank_id) else None,
                card_last4_raw=parsed.get("card_last4") if not card_id else None,
                amount=Decimal(str(parsed["amount"])),
                merchant_raw=parsed["merchant_name"],
                merchant_clean=merchant.get("merchant_clean"),
                category=merchant.get("category"),
                transaction_date=date.fromisoformat(parsed["transaction_date"]),
                transaction_type=parsed["transaction_type"],
                source="sms",
                raw_text=parsed.get("notes", ""),
                confidence_score=float(parsed.get("confidence", 1.0)),
                needs_review=float(parsed.get("confidence", 1.0)) < 0.5,
                inbox_id=uuid.UUID(inbox_id),
            ))
            return str(result.transaction_id) if not result.was_duplicate else None


async def _auto_learn_sender(sender: str, bank_id: str | None, inbox_id: str) -> None:
    if not bank_id:
        return
    from app.database import get_session
    from app.commands.ownership_commands import OwnershipCommands
    async with get_session() as session:
        async with session.begin():
            await OwnershipCommands(session).auto_learn_sender_id(sender, uuid.UUID(bank_id))
