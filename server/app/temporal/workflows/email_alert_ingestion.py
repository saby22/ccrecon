"""
Workflow 2: EmailAlertIngestionWorkflow
Same as SMS + cross-source dedup check. Fully deterministic.
"""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.temporal.activities.inbox import (
        BankResult,
        CardResult,
        auto_learn_sender,
        check_cross_source_dedup,
        check_transaction_dedup,
        lookup_bank_by_sender,
        lookup_card_by_bank_last4,
        save_transaction,
        update_inbox_status,
    )
    from app.temporal.activities.normalization import normalize_merchant
    from app.temporal.activities.ownership import AttributionInput, attribute_ownership
    from app.temporal.activities.parsing import load_raw_message, parse_sms_activity, run_keyword_filter
    from app.temporal.workflows.sms_ingestion import _mark

_RETRY_DB = RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=1), backoff_coefficient=2.0)
_RETRY_LLM = RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=2), backoff_coefficient=2.0)
_RETRY_ONCE = RetryPolicy(maximum_attempts=1)


@workflow.defn
class EmailAlertIngestionWorkflow:
    @workflow.run
    async def run(self, inbox_id: str) -> str:
        msg = await workflow.execute_activity(
            load_raw_message, inbox_id,
            start_to_close_timeout=timedelta(seconds=10), retry_policy=_RETRY_DB,
        )

        passed = await workflow.execute_activity(
            run_keyword_filter, msg.body,
            start_to_close_timeout=timedelta(seconds=5), retry_policy=_RETRY_ONCE,
        )
        if not passed:
            await _mark(inbox_id, "filtered")
            return "filtered"

        bank: BankResult = await workflow.execute_activity(
            lookup_bank_by_sender, msg.sender,
            start_to_close_timeout=timedelta(seconds=10), retry_policy=_RETRY_DB,
        )
        if not bank.found:
            await _mark(inbox_id, "failed", error=f"Unknown sender: {msg.sender}")
            return "failed_unknown_sender"

        parsed: dict | None = await workflow.execute_activity(
            parse_sms_activity, msg.body, bank.bank_name,
            start_to_close_timeout=timedelta(seconds=15), retry_policy=_RETRY_LLM,
        )
        if not parsed:
            await _mark(inbox_id, "filtered")
            return "filtered_not_transaction"

        card: CardResult = await workflow.execute_activity(
            lookup_card_by_bank_last4, bank.bank_id, parsed["card_last4"],
            start_to_close_timeout=timedelta(seconds=10), retry_policy=_RETRY_DB,
        )

        # Same-source dedup
        if await workflow.execute_activity(
            check_transaction_dedup,
            card.card_id, str(parsed["amount"]), parsed["transaction_date"], parsed["merchant_name"], "email_alert",
            start_to_close_timeout=timedelta(seconds=10), retry_policy=_RETRY_DB,
        ):
            await _mark(inbox_id, "completed")
            return "duplicate"

        # Cross-source dedup — skip if matching SMS exists within ±1 day
        if card.card_id and await workflow.execute_activity(
            check_cross_source_dedup,
            card.card_id, str(parsed["amount"]), parsed["transaction_date"],
            start_to_close_timeout=timedelta(seconds=10), retry_policy=_RETRY_DB,
        ):
            await _mark(inbox_id, "completed")
            return "duplicate_cross_source"

        merchant: dict = await workflow.execute_activity(
            normalize_merchant, parsed["merchant_name"],
            start_to_close_timeout=timedelta(seconds=15), retry_policy=_RETRY_LLM,
        )

        txn_result = await workflow.execute_activity(
            save_transaction, parsed, merchant, card, "email_alert", inbox_id,
            start_to_close_timeout=timedelta(seconds=15), retry_policy=_RETRY_DB,
        )
        if txn_result.was_duplicate:
            await _mark(inbox_id, "completed")
            return "duplicate"

        if not txn_result.was_orphan and txn_result.transaction_id and card.card_owner_id:
            await workflow.execute_activity(
                attribute_ownership,
                AttributionInput(
                    transaction_id=txn_result.transaction_id, card_id=card.card_id,
                    merchant_clean=merchant.get("merchant_clean"), is_bank_charge=False,
                    linked_transaction_id=None, amount=str(parsed["amount"]),
                    transaction_date=parsed["transaction_date"],
                ),
                start_to_close_timeout=timedelta(seconds=15), retry_policy=_RETRY_DB,
            )

        await workflow.execute_activity(
            auto_learn_sender, msg.sender, bank.bank_id,
            start_to_close_timeout=timedelta(seconds=5),
            retry_policy=RetryPolicy(maximum_attempts=1),
        )

        await _mark(inbox_id, "completed", workflow_id=workflow.info().workflow_id)
        return "orphaned" if txn_result.was_orphan else "processed"
