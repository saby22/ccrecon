"""TransactionQueries integration tests."""

from datetime import date
from decimal import Decimal

import pytest

from app.models.transaction import ReconciliationStatus, TransactionSource
from app.queries.transaction_queries import TransactionQueries
from tests.conftest import make_transaction


async def test_check_dedup_finds_existing(session, card):
    txn = make_transaction(card.id, source=TransactionSource.sms)
    session.add(txn)
    await session.flush()

    q = TransactionQueries(session)
    found = await q.check_dedup(card.id, txn.amount, txn.transaction_date, txn.merchant_raw, "sms")
    assert found is True


async def test_check_dedup_different_source_returns_false(session, card):
    txn = make_transaction(card.id, source=TransactionSource.sms)
    session.add(txn)
    await session.flush()

    q = TransactionQueries(session)
    found = await q.check_dedup(card.id, txn.amount, txn.transaction_date, txn.merchant_raw, "statement")
    assert found is False


async def test_needs_review_count(session, card):
    t1 = make_transaction(card.id, needs_review=True)
    t2 = make_transaction(card.id, needs_review=False, merchant_raw="OTHER")
    session.add_all([t1, t2])
    await session.flush()

    count = await TransactionQueries(session).needs_review_count(card.id, date(2025, 1, 1))
    assert count == 1


async def test_unmatched_by_card_returns_correct_rows(session, card):
    t1 = make_transaction(card.id, source=TransactionSource.sms,
                          reconciliation_status=ReconciliationStatus.unmatched)
    t2 = make_transaction(card.id, source=TransactionSource.statement,
                          reconciliation_status=ReconciliationStatus.matched, merchant_raw="OTHER")
    session.add_all([t1, t2])
    await session.flush()

    rows = await TransactionQueries(session).unmatched_by_card(card.id, date(2025, 1, 1))
    assert len(rows) == 1
    assert rows[0].id == t1.id


async def test_orphaned_returns_null_card_id(session, bank, member):
    from app.models.transaction import Transaction, TransactionType
    txn = Transaction(
        card_id=None, card_last4_raw="1234", bank_id_raw=bank.id,
        amount=Decimal("500"), merchant_raw="AMAZON",
        transaction_date=date(2025, 1, 15), transaction_type=TransactionType.debit,
        source=TransactionSource.sms,
        reconciliation_status=ReconciliationStatus.orphaned, raw_text="...",
    )
    session.add(txn)
    await session.flush()

    orphans = await TransactionQueries(session).orphaned("1234", bank.id)
    assert len(orphans) >= 1
    assert all(o.card_id is None for o in orphans)
