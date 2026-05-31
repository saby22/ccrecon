"""
Workflow 3: StatementProcessingWorkflow
5 activities: extract PDF → parse → save import → dedup+save lines → trigger reconciliation.
"""

import uuid
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy

with workflow.unsafe.imports_passed_through():
    from app.temporal.activities.parsing import parse_statement_activity


@workflow.defn
class StatementProcessingWorkflow:
    @workflow.run
    async def run(self, card_id: str, month_str: str, file_path: str) -> dict:
        from datetime import date
        month = date.fromisoformat(month_str)

        # 1. Extract PDF text
        text = await _extract_pdf(file_path)
        if text is None:
            return {"status": "needs_manual_password"}

        # 2. Get bank name for card
        bank_name = await _get_bank_for_card(card_id)

        # 3. Parse with LLM
        parsed = await workflow.execute_activity(
            parse_statement_activity, text, bank_name,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=RetryPolicy(maximum_attempts=3, initial_interval=timedelta(seconds=2),
                                     backoff_coefficient=2.0),
        )

        # 4. Save statement import metadata
        await _save_import(card_id, month_str, parsed, file_path)

        # 5. Dedup and save transaction lines
        saved, skipped = await _dedup_and_save(card_id, month_str, parsed)

        # 6. Trigger reconciliation as child workflow
        await workflow.execute_child_workflow(
            "ReconciliationWorkflow",
            args=[card_id, month_str, "statement_upload"],
            id=f"reconcile-{card_id}-{month_str}",
            task_queue=workflow.info().task_queue,
        )

        return {"saved": saved, "skipped": skipped}


async def _extract_pdf(file_path: str) -> str | None:
    try:
        from app.integrations.pdf import PDFExtractor
        with open(file_path, "rb") as f:
            return PDFExtractor().extract_text(f.read())
    except Exception:
        return None


async def _get_bank_for_card(card_id: str) -> str:
    from app.database import get_session
    from app.queries.card_queries import CardQueries
    async with get_session() as session:
        card = await CardQueries(session).by_id(uuid.UUID(card_id))
        if card:
            from app.queries.merchant_queries import MerchantQueries
            bank = await session.get(
                __import__("app.models.bank", fromlist=["Bank"]).Bank, card.bank_id
            )
            return bank.name if bank else "Unknown"
    return "Unknown"


async def _save_import(card_id: str, month_str: str, parsed: dict, file_path: str) -> None:
    from datetime import date
    from decimal import Decimal
    from app.database import get_session
    from app.commands.summary_commands import SummaryCommands
    from app.commands.card_commands import CardCommands
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        async with session.begin():
            metadata = {
                k: parsed.get(k)
                for k in ["payment_due_date", "total_amount_due", "minimum_amount_due",
                           "billing_period_start", "billing_period_end"]
                if parsed.get(k) is not None
            }
            await SummaryCommands(session).save_statement_import(
                uuid.UUID(card_id), m, metadata, file_path
            )
            # Update payment_due_day on card if changed
            if metadata.get("payment_due_date"):
                from datetime import date as d
                due_day = d.fromisoformat(metadata["payment_due_date"]).day
                await CardCommands(session).update_payment_due_day(uuid.UUID(card_id), due_day)


async def _dedup_and_save(card_id: str, month_str: str, parsed: dict) -> tuple[int, int]:
    from datetime import date
    from decimal import Decimal
    from app.database import get_session
    from app.commands.transaction_commands import CreateTransactionInput, TransactionCommands
    from app.queries.transaction_queries import TransactionQueries
    from app.integrations.llm import LiteLLMClient

    saved = 0
    skipped = 0
    m = date.fromisoformat(month_str)

    async with get_session() as session:
        async with session.begin():
            q = TransactionQueries(session)
            cmd = TransactionCommands(session)
            client = LiteLLMClient()

            bank_charge_types = {"fee", "interest", "annual_fee", "gst", "reward_redemption"}

            for line in parsed.get("transactions", []):
                txn_date = date.fromisoformat(line["transaction_date"])
                amount = Decimal(str(line["amount"]))
                is_dup = await q.check_dedup(uuid.UUID(card_id), amount, txn_date, line["merchant_raw"], "statement")
                if is_dup:
                    skipped += 1
                    continue

                norm = await client.normalize_merchant(line["merchant_raw"])
                is_bank_charge = line.get("is_bank_charge", False) or line["transaction_type"] in bank_charge_types

                result = await cmd.create(CreateTransactionInput(
                    card_id=uuid.UUID(card_id),
                    amount=amount,
                    merchant_raw=line["merchant_raw"],
                    merchant_clean=norm.merchant_clean,
                    category=norm.category,
                    transaction_date=txn_date,
                    transaction_type=line["transaction_type"],
                    source="statement",
                    raw_text=line["merchant_raw"],
                    confidence_score=float(line.get("confidence", 1.0)),
                    is_bank_charge=is_bank_charge,
                ))
                if not result.was_duplicate:
                    saved += 1
                else:
                    skipped += 1

    return saved, skipped
