"""
Workflow 1: SMSIngestionWorkflow

Temporal best practices:
- workflow.run() contains ZERO I/O — only activity calls
- All multi-arg activities use args=[] (Temporal SDK requirement)
- Each activity has explicit start_to_close_timeout and RetryPolicy
- Workflow ID deterministic (sms-{inbox_id}) → safe to dedup on retry
- Cleanup (status update) runs on every exit path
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
    from app.temporal.activities.parsing import (
        load_raw_message,
        parse_sms_activity,
        run_keyword_filter,
    )

_RETRY_DB = RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=1), backoff_coefficient=2.0)
_RETRY_LLM = RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=2), backoff_coefficient=2.0)
_RETRY_ONCE = RetryPolicy(maximum_attempts=1)


@workflow.defn
class SMSIngestionWorkflow:
    @workflow.run
    async def run(self, inbox_id: str) -> str:
        # 1. Load raw message
        msg = await workflow.execute_activity(
            load_raw_message, inbox_id,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=_RETRY_DB,
        )

        # 2. Keyword filter
        passed = await workflow.execute_activity(
            run_keyword_filter, msg.body,
            start_to_close_timeout=timedelta(seconds=5),
            retry_policy=_RETRY_ONCE,
        )
        if not passed:
            await _mark(inbox_id, "filtered")
            return "filtered"

        # 3. Lookup bank by sender ID
        bank: BankResult = await workflow.execute_activity(
            lookup_bank_by_sender, msg.sender,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=_RETRY_DB,
        )
        if not bank.found:
            await _mark(inbox_id, "failed", error=f"Unknown sender: {msg.sender}")
            return "failed_unknown_sender"

        # 4. Parse SMS with LLM
        parsed: dict | None = await workflow.execute_activity(
            parse_sms_activity,
            args=[msg.body, bank.bank_name],
            start_to_close_timeout=timedelta(seconds=15),
            retry_policy=_RETRY_LLM,
        )
        if not parsed:
            await _mark(inbox_id, "filtered")
            return "filtered_not_transaction"

        # 5. Lookup card
        card: CardResult = await workflow.execute_activity(
            lookup_card_by_bank_last4,
            args=[bank.bank_id, parsed["card_last4"]],
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=_RETRY_DB,
        )

        # 6. Same-source dedup
        is_dup = await workflow.execute_activity(
            check_transaction_dedup,
            args=[card.card_id, str(parsed["amount"]), parsed["transaction_date"], parsed["merchant_name"], "sms"],
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=_RETRY_DB,
        )
        if is_dup:
            await _mark(inbox_id, "completed")
            return "duplicate"

        # 7. Cross-source dedup — skip if matching email_alert exists within ±1 day
        if card.card_id and await workflow.execute_activity(
            check_cross_source_dedup,
            args=[card.card_id, str(parsed["amount"]), parsed["transaction_date"]],
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=_RETRY_DB,
        ):
            await _mark(inbox_id, "completed")
            return "duplicate_cross_source"

        # 8. Normalize merchant
        merchant: dict = await workflow.execute_activity(
            normalize_merchant, parsed["merchant_name"],
            start_to_close_timeout=timedelta(seconds=15),
            retry_policy=_RETRY_LLM,
        )

        # 9. Save transaction
        txn_result = await workflow.execute_activity(
            save_transaction,
            args=[parsed, merchant, card, "sms", inbox_id],
            start_to_close_timeout=timedelta(seconds=15),
            retry_policy=_RETRY_DB,
        )
        if txn_result.was_duplicate:
            await _mark(inbox_id, "completed")
            return "duplicate"

        # 10. Attribute ownership (skip for orphans)
        if not txn_result.was_orphan and txn_result.transaction_id and card.card_owner_id:
            await workflow.execute_activity(
                attribute_ownership,
                AttributionInput(
                    transaction_id=txn_result.transaction_id,
                    card_id=card.card_id,
                    merchant_clean=merchant.get("merchant_clean"),
                    is_bank_charge=False,
                    linked_transaction_id=None,
                    amount=str(parsed["amount"]),
                    transaction_date=parsed["transaction_date"],
                ),
                start_to_close_timeout=timedelta(seconds=15),
                retry_policy=_RETRY_DB,
            )

        # 11. Auto-learn sender ID (best effort, no retry)
        await workflow.execute_activity(
            auto_learn_sender,
            args=[msg.sender, bank.bank_id],
            start_to_close_timeout=timedelta(seconds=5),
            retry_policy=_RETRY_ONCE,
        )

        await _mark(inbox_id, "completed", workflow_id=workflow.info().workflow_id)
        return "orphaned" if txn_result.was_orphan else "processed"


async def _mark(inbox_id: str, status: str, workflow_id: str | None = None, error: str | None = None) -> None:
    await workflow.execute_activity(
        update_inbox_status,
        args=[inbox_id, status, workflow_id, error],
        start_to_close_timeout=timedelta(seconds=10),
        retry_policy=RetryPolicy(maximum_attempts=3),
    )
