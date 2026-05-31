from dataclasses import dataclass
from decimal import Decimal
from uuid import uuid4

import pytest

from app.domain.summary_math import compute_totals, compute_ownership_breakdown


@dataclass
class FakeTxn:
    id: object
    amount: Decimal
    transaction_type: str
    is_bank_charge: bool = False
    reconciliation_status: str = "matched"
    owner_id: object = None
    split_type: str = "full"


OWNER = uuid4()


def test_summary_correct_totals():
    txns = [
        FakeTxn(uuid4(), Decimal("500"), "debit"),
        FakeTxn(uuid4(), Decimal("100"), "refund"),
    ]
    totals = compute_totals(txns)
    assert totals.total_purchases == Decimal("500")
    assert totals.total_refunds == Decimal("100")
    assert totals.total_billed == Decimal("400")


def test_summary_bank_charges_added():
    txns = [
        FakeTxn(uuid4(), Decimal("500"), "debit"),
        FakeTxn(uuid4(), Decimal("2500"), "annual_fee", is_bank_charge=True),
    ]
    totals = compute_totals(txns)
    assert totals.total_bank_charges == Decimal("2500")
    assert totals.total_billed == Decimal("3000")


def test_summary_rewards_deducted():
    txns = [
        FakeTxn(uuid4(), Decimal("1000"), "debit"),
        FakeTxn(uuid4(), Decimal("100"), "reward_redemption"),
    ]
    totals = compute_totals(txns)
    assert totals.total_rewards == Decimal("100")
    assert totals.total_billed == Decimal("900")


def test_summary_skips_orphaned():
    txns = [
        FakeTxn(uuid4(), Decimal("500"), "debit"),
        FakeTxn(uuid4(), Decimal("999"), "debit", reconciliation_status="orphaned"),
    ]
    totals = compute_totals(txns)
    assert totals.total_purchases == Decimal("500")


def test_summary_handles_refund_deduction():
    txns = [
        FakeTxn(uuid4(), Decimal("1000"), "debit"),
        FakeTxn(uuid4(), Decimal("200"), "credit"),
        FakeTxn(uuid4(), Decimal("300"), "reversal"),
    ]
    totals = compute_totals(txns)
    assert totals.total_refunds == Decimal("500")
    assert totals.total_billed == Decimal("500")


def test_ownership_breakdown_self():
    txn_id = uuid4()
    txns = [FakeTxn(txn_id, Decimal("500"), "debit", owner_id=OWNER, split_type="full")]
    breakdown = compute_ownership_breakdown(txns, {}, OWNER, Decimal("0"), Decimal("0"))
    assert breakdown.amount_self == Decimal("500")
    assert breakdown.you_pay == Decimal("500")
