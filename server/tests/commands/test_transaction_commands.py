"""TransactionCommands integration tests. Require real DB."""

import pytest
from datetime import date
from decimal import Decimal

from app.commands.transaction_commands import CreateTransactionInput, MatchInput, TransactionCommands
from app.models.transaction import ReconciliationStatus, TransactionSource, TransactionType
from tests.conftest import make_transaction


async def test_create_transaction_success(session, card):
    cmd = TransactionCommands(session)
    result = await cmd.create(CreateTransactionInput(
        card_id=card.id,
        amount=Decimal("500"),
        merchant_raw="SWIGGY",
        transaction_date=date(2025, 1, 15),
        transaction_type="debit",
        source="sms",
        raw_text="...",
    ))
    assert result.was_duplicate is False
    assert result.transaction_id is not None


async def test_create_transaction_duplicate_returns_flag(session, card):
    cmd = TransactionCommands(session)
    inp = CreateTransactionInput(
        card_id=card.id, amount=Decimal("486"), merchant_raw="SWIGGY",
        transaction_date=date(2025, 1, 15), transaction_type="debit", source="sms", raw_text="..."
    )
    r1 = await cmd.create(inp)
    r2 = await cmd.create(inp)
    assert r1.was_duplicate is False
    assert r2.was_duplicate is True


async def test_match_links_both_rows(session, card):
    sms = make_transaction(card.id, source=TransactionSource.sms)
    stmt = make_transaction(card.id, source=TransactionSource.statement)
    session.add_all([sms, stmt])
    await session.flush()

    cmd = TransactionCommands(session)
    await cmd.match(MatchInput(statement_id=stmt.id, alert_id=sms.id, confidence=1.0))
    await session.flush()

    await session.refresh(sms)
    await session.refresh(stmt)
    assert sms.matched_transaction_id == stmt.id
    assert stmt.matched_transaction_id == sms.id
    assert sms.reconciliation_status == ReconciliationStatus.matched


async def test_unmatch_separates_pair(session, card):
    sms = make_transaction(card.id, source=TransactionSource.sms)
    stmt = make_transaction(card.id, source=TransactionSource.statement)
    session.add_all([sms, stmt])
    await session.flush()

    cmd = TransactionCommands(session)
    await cmd.match(MatchInput(statement_id=stmt.id, alert_id=sms.id, confidence=1.0))
    await cmd.unmatch(stmt.id)

    await session.refresh(sms)
    await session.refresh(stmt)
    assert stmt.matched_transaction_id is None
    assert sms.matched_transaction_id is None
    assert stmt.reconciliation_status == ReconciliationStatus.statement_only
    assert sms.reconciliation_status == ReconciliationStatus.sms_only


async def test_dispute_sets_status(session, card):
    txn = make_transaction(card.id)
    session.add(txn)
    await session.flush()

    await TransactionCommands(session).dispute(txn.id, notes="Investigating")
    await session.refresh(txn)
    assert txn.reconciliation_status == ReconciliationStatus.disputed
    assert txn.needs_review is True
    assert txn.notes == "Investigating"


async def test_mark_recurring_sets_matched(session, card):
    txn = make_transaction(card.id, source=TransactionSource.statement,
                           reconciliation_status=ReconciliationStatus.statement_only)
    session.add(txn)
    await session.flush()

    await TransactionCommands(session).mark_recurring(txn.id)
    await session.refresh(txn)
    assert txn.reconciliation_status == ReconciliationStatus.matched
