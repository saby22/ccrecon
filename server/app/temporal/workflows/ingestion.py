from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.temporal.activities.inbox import (
        ParseAndIdentifyResult,
        parse_and_identify_card,
        save_transaction,
        update_inbox_status,
    )
    from app.temporal.activities.parsing import (
        load_raw_message,
        run_keyword_filter,
    )

_RETRY_DB = RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=1), backoff_coefficient=2.0)
_RETRY_LLM = RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=2), backoff_coefficient=2.0)
_RETRY_ONCE = RetryPolicy(maximum_attempts=1)


@workflow.defn
class IngestionWorkflow:
    @workflow.run
    async def run(self, inbox_id: str) -> str:
        try:
            return await self._run(inbox_id)
        except Exception as exc:
            # Activity exhausted retries or unexpected error — mark failed so
            # inbox doesn't stay stuck at "processing" forever.
            await _mark(inbox_id, "failed", workflow_id=workflow.info().workflow_id, error=str(exc))
            raise  # re-raise so Temporal also marks the workflow Failed

    async def _run(self, inbox_id: str) -> str:
        # 1. Load raw message, mark processing, resolve device → person.
        #    Returns None if already in terminal status (completed/filtered/failed).
        msg = await workflow.execute_activity(
            load_raw_message, inbox_id,
            start_to_close_timeout=timedelta(seconds=10),
            retry_policy=_RETRY_DB,
        )
        if msg is None:
            return "already_terminal"

        # 2. Keyword filter — fast check before hitting LLM
        passed = await workflow.execute_activity(
            run_keyword_filter, msg.body,
            start_to_close_timeout=timedelta(seconds=5),
            retry_policy=_RETRY_ONCE,
        )
        if not passed:
            await _mark(inbox_id, "filtered")
            return "filtered"

        # 3. Single LLM call: parse SMS + identify card
        #    Cards scoped to person when device_id is registered
        result: ParseAndIdentifyResult = await workflow.execute_activity(
            parse_and_identify_card,
            args=[msg.body, msg.sender, msg.person_id],
            start_to_close_timeout=timedelta(seconds=25),
            retry_policy=_RETRY_LLM,
        )

        if result.parsed is None:
            await _mark(inbox_id, "filtered")
            return "filtered_not_transaction"

        # 4. Stage transaction (dedup via unique index; reconciliation triggered by CDC)
        await workflow.execute_activity(
            save_transaction,
            args=[result.parsed, {}, result.card, msg.source_type, inbox_id],
            start_to_close_timeout=timedelta(seconds=15),
            retry_policy=_RETRY_DB,
        )

        await _mark(inbox_id, "completed", workflow_id=workflow.info().workflow_id)
        return "staged"


async def _mark(inbox_id: str, status: str, workflow_id: str | None = None, error: str | None = None) -> None:
    await workflow.execute_activity(
        update_inbox_status,
        args=[inbox_id, status, workflow_id, error],
        start_to_close_timeout=timedelta(seconds=10),
        retry_policy=RetryPolicy(maximum_attempts=3),
    )
