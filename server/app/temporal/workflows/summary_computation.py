"""
Workflow 5: SummaryComputationWorkflow
4 activities: check status → aggregate → ownership breakdown → upsert.
"""

from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.temporal.activities.summary import (
        aggregate_transactions,
        check_month_status,
        compute_ownership_breakdown_activity,
        upsert_summary,
    )


@workflow.defn
class SummaryComputationWorkflow:
    @workflow.run
    async def run(self, card_id: str, month_str: str) -> dict:
        _r1 = RetryPolicy(maximum_attempts=1)

        # 1. Check if month is closed — skip if so
        status = await workflow.execute_activity(
            check_month_status, card_id, month_str,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=_r1,
        )
        if status == "complete":
            return {"skipped": True, "reason": "month_already_closed"}

        # 2. Aggregate totals
        totals = await workflow.execute_activity(
            aggregate_transactions, card_id, month_str,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=_r1,
        )

        # 3. Ownership breakdown
        ownership = await workflow.execute_activity(
            compute_ownership_breakdown_activity, card_id, month_str, totals,
            start_to_close_timeout=timedelta(seconds=30),
            retry_policy=_r1,
        )

        # 4. Upsert summary
        await workflow.execute_activity(
            upsert_summary, card_id, month_str, totals, ownership,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=_r1,
        )

        return {"totals": totals, "ownership": ownership}
