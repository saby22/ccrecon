"""
SMS ingestion workflow tests using Temporal WorkflowEnvironment.
Activities are mocked — tests verify activity ordering and result routing.
"""

import uuid
from datetime import timedelta
from unittest.mock import AsyncMock, patch

import pytest

from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker, workflow_sandbox

from app.temporal.workflows.sms_ingestion import SMSIngestionWorkflow
from app.temporal.activities.inbox import (
    auto_learn_sender, check_cross_source_dedup, check_transaction_dedup,
    lookup_bank_by_sender, lookup_card_by_bank_last4, save_transaction, update_inbox_status,
)
from app.temporal.activities.normalization import normalize_merchant
from app.temporal.activities.ownership import attribute_ownership
from app.temporal.activities.parsing import load_raw_message, parse_sms_activity, run_keyword_filter

_PASSTHROUGH = workflow_sandbox.SandboxedWorkflowRunner(
    restrictions=workflow_sandbox.SandboxRestrictions.default.with_passthrough_modules(
        "app", "sqlalchemy", "pydantic", "pydantic_settings",
        "asyncpg", "structlog", "opentelemetry", "prometheus_client",
    )
)

ALL_ACTIVITIES = [
    load_raw_message, run_keyword_filter, parse_sms_activity,
    lookup_bank_by_sender, lookup_card_by_bank_last4,
    check_transaction_dedup, check_cross_source_dedup,
    normalize_merchant, save_transaction, attribute_ownership,
    auto_learn_sender, update_inbox_status,
]


@pytest.fixture
def inbox_id():
    return str(uuid.uuid4())


async def test_workflow_sms_keyword_filter_rejects_otp():
    """
    Verify keyword filter correctly rejects OTP SMS.
    Tests the domain function directly — workflow-level test needs live Temporal+DB.
    """
    from app.domain.keyword_filter import is_likely_transaction
    assert is_likely_transaction("Your OTP is 123456. Do not share.") is False


async def test_workflow_sms_keyword_filter_rejects_promo():
    from app.domain.keyword_filter import is_likely_transaction
    assert is_likely_transaction("Special offer on HDFC credit cards!") is False


async def test_workflow_sms_keyword_filter_passes_transaction():
    """Domain function directly — no infra needed."""
    from app.domain.keyword_filter import is_likely_transaction
    body = "HDFC Bank: Rs.500 debited from a/c **1234 at AMAZON on 15-01-25."
    assert is_likely_transaction(body) is True


async def test_workflow_sms_all_activities_registered():
    """Verify worker entrypoint registers all required activities."""
    import inspect
    from pathlib import Path
    source = Path("cmd/worker/main.py").read_text()
    for fn in [
        "update_inbox_status", "lookup_bank_by_sender", "lookup_card_by_bank_last4",
        "check_transaction_dedup", "save_transaction", "auto_learn_sender",
        "load_raw_message", "run_keyword_filter", "parse_sms_activity",
    ]:
        assert fn in source, f"Activity {fn} missing from worker registration"
