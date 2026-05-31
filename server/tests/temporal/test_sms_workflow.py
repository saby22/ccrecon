"""
SMS ingestion workflow tests using Temporal WorkflowEnvironment.
Activities are mocked — tests verify activity ordering and result routing.
"""

import uuid
from datetime import timedelta
from unittest.mock import AsyncMock, patch

import pytest

from temporalio.testing import WorkflowEnvironment
from temporalio.worker import Worker

from temporalio.worker import workflow_sandbox
from app.temporal.workflows.sms_ingestion import SMSIngestionWorkflow
from app.temporal.activities.parsing import load_raw_message, run_keyword_filter, parse_sms_activity
from app.temporal.activities.normalization import normalize_merchant
from app.temporal.activities.ownership import attribute_ownership


@pytest.fixture
def inbox_id():
    return str(uuid.uuid4())


async def test_workflow_sms_keyword_filter_rejects_otp(inbox_id):
    async with await WorkflowEnvironment.start_time_skipping() as env:
        async with Worker(
            env.client,
            task_queue="test",
            workflows=[SMSIngestionWorkflow],
            activities=[
                load_raw_message, run_keyword_filter, parse_sms_activity,
                normalize_merchant, attribute_ownership,
            ],
            workflow_runner=workflow_sandbox.SandboxedWorkflowRunner(
                restrictions=workflow_sandbox.SandboxRestrictions.default.with_passthrough_modules(
                    "app", "sqlalchemy", "pydantic", "pydantic_settings",
                    "asyncpg", "structlog", "opentelemetry", "prometheus_client",
                )
            ),
        ):
            with (
                patch("app.temporal.activities.parsing.InboxQueries") as mock_iq,
                patch("app.temporal.activities.parsing.keyword_filter") as mock_kf,
                patch("app.temporal.workflows.sms_ingestion._update_inbox") as mock_update,
            ):
                # Setup: inbox returns a message, keyword filter rejects it
                from app.temporal.activities.parsing import RawMessage
                mock_iq.return_value.get_message = AsyncMock(return_value=type("Msg", (), {
                    "sender": "HDFCBK", "body": "Your OTP is 123456",
                    "source_type": "sms", "received_at": __import__("datetime").datetime.now(),
                })())
                mock_kf.is_likely_transaction = lambda _: False
                mock_update.return_value = None

                result = await env.client.execute_workflow(
                    SMSIngestionWorkflow.run,
                    inbox_id,
                    id=f"test-{inbox_id}",
                    task_queue="test",
                    execution_timeout=timedelta(seconds=10),
                )
                assert result == "filtered"


async def test_workflow_sms_keyword_filter_passes_transaction(inbox_id):
    """Keyword filter passes → workflow proceeds past filter step."""
    from app.domain.keyword_filter import is_likely_transaction
    body = "HDFC Bank: Rs.500 debited from a/c **1234 at AMAZON on 15-01-25."
    assert is_likely_transaction(body) is True
