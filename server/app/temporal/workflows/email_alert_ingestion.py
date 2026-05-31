"""
Workflow 2: EmailAlertIngestionWorkflow
Identical to SMS but source='email_alert' and includes cross-source dedup.
"""

import uuid
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.temporal.activities.normalization import normalize_merchant
    from app.temporal.activities.ownership import AttributionInput, attribute_ownership
    from app.temporal.activities.parsing import load_raw_message, parse_sms_activity, run_keyword_filter
    from app.temporal.workflows.sms_ingestion import (
        _auto_learn_sender, _check_dedup, _get_bank_name,
        _lookup_card, _save_transaction, _update_inbox,
    )


@workflow.defn
class EmailAlertIngestionWorkflow:
    @workflow.run
    async def run(self, inbox_id: str) -> str:
        msg = await workflow.execute_activity(
            load_raw_message, inbox_id,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )

        is_txn = await workflow.execute_activity(
            run_keyword_filter, msg.body,
            start_to_close_timeout=timedelta(seconds=5),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )
        if not is_txn:
            await _update_inbox(inbox_id, "filtered")
            return "filtered"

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

        card_id, bank_id = await _lookup_card(parsed["card_last4"], bank_name, inbox_id)

        # Same-source dedup
        if await _check_dedup(card_id, parsed, "email_alert"):
            await _update_inbox(inbox_id, "completed")
            return "duplicate"

        # Cross-source dedup (check for existing SMS)
        if card_id and await _cross_source_dedup(card_id, parsed):
            await _update_inbox(inbox_id, "completed")
            return "duplicate_cross_source"

        merchant = await workflow.execute_activity(
            normalize_merchant, parsed["merchant_name"],
            start_to_close_timeout=timedelta(seconds=15),
            retry_policy=RetryPolicy(maximum_attempts=2),
        )

        txn_id = await _save_transaction(parsed, merchant, card_id, bank_id, inbox_id)
        if card_id and txn_id:
            await workflow.execute_activity(
                attribute_ownership,
                AttributionInput(
                    transaction_id=txn_id, card_id=card_id,
                    merchant_clean=merchant.get("merchant_clean"),
                    is_bank_charge=False, linked_transaction_id=None,
                    amount=str(parsed["amount"]), transaction_date=parsed["transaction_date"],
                ),
                start_to_close_timeout=timedelta(seconds=10),
                retry_policy=RetryPolicy(maximum_attempts=1),
            )

        await _update_inbox(inbox_id, "completed")
        return "processed"


async def _cross_source_dedup(card_id: str, parsed: dict) -> bool:
    from app.database import get_session
    from app.queries.transaction_queries import TransactionQueries
    from decimal import Decimal
    from datetime import date
    async with get_session() as session:
        return await TransactionQueries(session).check_cross_source(
            uuid.UUID(card_id),
            Decimal(str(parsed["amount"])),
            date.fromisoformat(parsed["transaction_date"]),
        )
