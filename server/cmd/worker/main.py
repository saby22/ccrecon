"""Temporal worker entrypoint — registers all workflows and activities."""

import asyncio
import logging

from temporalio.client import Client
from temporalio.worker import Worker

from app.config import settings
from app.observability.logging import setup_logging
from app.observability.tracing import setup_tracing
from app.temporal.activities.inbox import (
    parse_and_identify_card,
    save_transaction,
    update_inbox_status,
)
from app.temporal.activities.normalization import normalize_merchant
from app.temporal.activities.ownership import attribute_ownership
from app.temporal.activities.parsing import (
    load_raw_message,
    parse_sms_activity,
    parse_statement_activity,
    run_keyword_filter,
)
from app.temporal.activities.reconciliation import (
    bucket_remaining,
    link_refunds,
    list_cards_with_pending,
    load_transaction_sets,
    pass1_exact_match,
    pass2_fuzzy_date_match,
    pass3_ai_merchant_match,
    separate_bank_charges,
)
from app.temporal.activities.summary import (
    aggregate_transactions,
    check_month_status,
    compute_ownership_breakdown_activity,
    upsert_summary,
)
from app.temporal.workflows.ingestion import IngestionWorkflow
from app.temporal.workflows.reconciliation import ReconciliationWorkflow
from app.temporal.workflows.statement_processing import StatementProcessingWorkflow
from app.temporal.workflows.summary_computation import SummaryComputationWorkflow

setup_logging()
setup_tracing(settings.OTEL_SERVICE_NAME)
logger = logging.getLogger(__name__)


_WORKFLOWS = [
    IngestionWorkflow,
    ReconciliationWorkflow,
    StatementProcessingWorkflow,
    SummaryComputationWorkflow,
]

_ACTIVITIES = [
    # Inbox + persistence
    update_inbox_status,
    parse_and_identify_card,
    save_transaction,
    # Parsing
    load_raw_message,
    run_keyword_filter,
    parse_sms_activity,
    parse_statement_activity,
    # Normalization
    normalize_merchant,
    # Ownership
    attribute_ownership,
    # Reconciliation
    list_cards_with_pending,
    load_transaction_sets,
    separate_bank_charges,
    pass1_exact_match,
    pass2_fuzzy_date_match,
    pass3_ai_merchant_match,
    link_refunds,
    bucket_remaining,
    # Summary
    check_month_status,
    aggregate_transactions,
    compute_ownership_breakdown_activity,
    upsert_summary,
]


async def main() -> None:
    client = await Client.connect(
        settings.TEMPORAL_ADDRESS,
        namespace=settings.TEMPORAL_NAMESPACE,
    )

    queues = [q.strip() for q in settings.TEMPORAL_TASK_QUEUES.split(",") if q.strip()]
    workers = [
        Worker(client, task_queue=q, workflows=_WORKFLOWS, activities=_ACTIVITIES)
        for q in queues
    ]

    logger.info("temporal_workers_started", task_queues=queues)
    await asyncio.gather(*[w.run() for w in workers])


if __name__ == "__main__":
    asyncio.run(main())
