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
from app.observability.metrics import keyword_filter_total
from app.queries.inbox_queries import InboxQueries


@dataclass
class RawMessage:
    inbox_id: str
    sender: str
    body: str
    source_type: str
    received_at: str
    locale_id: str | None = None
    person_id: str | None = None  # resolved from device_id → devices table


_TERMINAL_STATUSES = {"completed", "filtered", "failed"}


@activity.defn
async def load_raw_message(inbox_id: str) -> RawMessage | None:
    """
    Loads inbox row, marks it processing, resolves device → person.
    Returns None if already in a terminal status (workflow re-run guard).
    """
    async with get_session() as session:
        async with session.begin():
            queries = InboxQueries(session)
            msg = await queries.get_message(uuid.UUID(inbox_id))
            if not msg:
                raise ValueError(f"Inbox message {inbox_id} not found")

            # Skip if already terminal — protects against manual re-runs on finished rows
            if msg.status in _TERMINAL_STATUSES:
                return None

            # Mark processing inside the same transaction as the read
            msg.status = "processing"

            person_id: str | None = None
            if msg.device_id:
                from sqlalchemy import select
                from app.models.device import Device
                result = await session.execute(
                    select(Device).where(Device.device_id == msg.device_id, Device.is_active.is_(True))
                )
                device = result.scalar_one_or_none()
                if device:
                    person_id = str(device.person_id)

    return RawMessage(
        inbox_id=inbox_id,
        sender=msg.sender,
        body=msg.body,
        source_type=msg.source_type,
        received_at=msg.received_at.isoformat(),
        locale_id=str(msg.locale_id) if msg.locale_id else None,
        person_id=person_id,
    )


@activity.defn
async def run_keyword_filter(body: str) -> bool:
    result = keyword_filter.is_likely_transaction(body)
    keyword_filter_total.labels(result="passed" if result else "rejected").inc()
    logger.info("keyword_filter", result="passed" if result else "rejected", body_length=len(body))
    return result


@activity.defn
async def parse_sms_activity(body: str, sender: str, locale_id: str | None = None) -> dict | None:
    async with get_session() as session:
        from app.queries.prompt_queries import PromptQueries
        import uuid as _uuid
        lid = _uuid.UUID(locale_id) if locale_id else None
        prompt = await PromptQueries(session).get_prompt_with_fallback(lid, "sms_parser")
    client = LiteLLMClient()
    result: ParsedSMS | None = await client.parse_sms(body, sender, system_prompt=prompt)
    if not result:
        return None
    return result.model_dump(mode="json")


@activity.defn
async def parse_statement_activity(text: str, bank_format: str) -> dict:
    client = LiteLLMClient()
    result: StatementParseResult = await client.parse_statement(text, bank_format)
    return result.model_dump(mode="json")
