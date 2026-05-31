"""
Workflow 4: ReconciliationWorkflow
9 activities: load → separate bank charges → pass1 → pass2 → pass3 → link refunds → bucket → ownership → summary.
"""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.temporal.activities.reconciliation import (
        bucket_remaining,
        link_refunds,
        load_transaction_sets,
        pass1_exact_match,
        pass2_fuzzy_date_match,
        pass3_ai_merchant_match,
        separate_bank_charges,
    )


_RETRY_1 = RetryPolicy(maximum_attempts=1)
_RETRY_2 = RetryPolicy(maximum_attempts=2)


@workflow.defn
class ReconciliationWorkflow:
    @workflow.run
    async def run(self, card_id: str, month_str: str, trigger: str = "manual") -> dict:
        # 1. Load sets (info only)
        sets = await workflow.execute_activity(
            load_transaction_sets, card_id, month_str,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=_RETRY_1,
        )

        # 2. Separate bank charges
        charges = await workflow.execute_activity(
            separate_bank_charges, card_id, month_str,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=_RETRY_1,
        )

        # 3. Pass 1: exact match
        p1 = await workflow.execute_activity(
            pass1_exact_match, card_id, month_str,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=_RETRY_1,
        )

        # 4. Pass 2: fuzzy date
        p2 = await workflow.execute_activity(
            pass2_fuzzy_date_match, card_id, month_str,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=_RETRY_1,
        )

        # 5. Pass 3: AI merchant
        p3 = await workflow.execute_activity(
            pass3_ai_merchant_match, card_id, month_str,
            start_to_close_timeout=timedelta(seconds=120),
            retry_policy=_RETRY_2,
        )

        # 6. Link refunds
        refund_links = await workflow.execute_activity(
            link_refunds, card_id, month_str,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=_RETRY_1,
        )

        # 7. Bucket remaining
        bucketed = await workflow.execute_activity(
            bucket_remaining, card_id, month_str,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=_RETRY_1,
        )

        # 8-9. Trigger summary as child workflow
        await workflow.execute_child_workflow(
            "SummaryComputationWorkflow",
            args=[card_id, month_str],
            id=f"summary-{card_id}-{month_str}",
            task_queue=workflow.info().task_queue,
        )

        return {
            "bank_charges_auto_matched": charges,
            "exact_matches": p1,
            "fuzzy_matches": p2,
            "ai_matches": p3,
            "refund_links": refund_links,
            **bucketed,
        }
