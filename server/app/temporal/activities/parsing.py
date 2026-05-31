"""
Parsing activities: load raw message, keyword filter, parse SMS/statement.
Each activity is thin: query/domain/integration → result.
"""

import uuid
from dataclasses import dataclass
from datetime import datetime

from temporalio import activity

from app.database import get_session
from app.domain import keyword_filter
from app.integrations.llm import LiteLLMClient, ParsedSMS, StatementParseResult
from app.observability.logging import logger
from app.observability.metrics import keyword_filter_total, llm_api_calls_total
from app.queries.inbox_queries import InboxQueries
from app.queries.merchant_queries import MerchantQueries


@dataclass
class RawMessage:
    inbox_id: str
    sender: str
    body: str
    source_type: str
    received_at: str


@activity.defn
async def load_raw_message(inbox_id: str) -> RawMessage:
    async with get_session() as session:
        queries = InboxQueries(session)
        msg = await queries.get_message(uuid.UUID(inbox_id))
        if not msg:
            raise ValueError(f"Inbox message {inbox_id} not found")
        return RawMessage(
            inbox_id=inbox_id,
            sender=msg.sender,
            body=msg.body,
            source_type=msg.source_type,
            received_at=msg.received_at.isoformat(),
        )


@activity.defn
async def run_keyword_filter(body: str) -> bool:
    result = keyword_filter.is_likely_transaction(body)
    keyword_filter_total.labels(result="passed" if result else "rejected").inc()
    logger.info("keyword_filter", result="passed" if result else "rejected", body_length=len(body))
    return result


@activity.defn
async def parse_sms_activity(body: str, bank_name: str) -> dict | None:
    client = LiteLLMClient()
    result: ParsedSMS | None = await client.parse_sms(body, bank_name)
    if not result:
        return None
    return result.model_dump(mode="json")


@activity.defn
async def parse_statement_activity(text: str, bank_format: str) -> dict:
    client = LiteLLMClient()
    result: StatementParseResult = await client.parse_statement(text, bank_format)
    return result.model_dump(mode="json")
