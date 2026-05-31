from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from uuid import uuid4

import pytest

from app.domain.refund_linking import find_refund_matches


@dataclass
class FakeTxn:
    id: object
    amount: Decimal
    transaction_date: date
    merchant_clean: str = "Amazon"
    merchant_raw: str = "AMAZON.IN"
    linked_transaction_id: object = None


def test_refund_linked_full():
    purchase = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 10))
    refund = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 15))
    results = find_refund_matches([refund], [purchase])
    assert len(results) == 1
    assert results[0].purchase_id == purchase.id
    assert results[0].is_partial is False


def test_refund_linked_partial():
    purchase = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 10))
    refund = FakeTxn(uuid4(), Decimal("200"), date(2025, 1, 15))
    results = find_refund_matches([refund], [purchase])
    assert len(results) == 1
    assert results[0].is_partial is True


def test_refund_date_before_purchase_no_match():
    purchase = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 15))
    refund = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 10))
    results = find_refund_matches([refund], [purchase])
    assert len(results) == 0


def test_refund_amount_exceeds_purchase_no_match():
    purchase = FakeTxn(uuid4(), Decimal("300"), date(2025, 1, 10))
    refund = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 15))
    results = find_refund_matches([refund], [purchase])
    assert len(results) == 0


def test_refund_ambiguous_multiple_candidates_flagged():
    p1 = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 10), merchant_clean="Amazon")
    p2 = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 11), merchant_clean="Amazon")
    refund = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 15), merchant_clean="Amazon")
    results = find_refund_matches([refund], [p1, p2])
    assert len(results) == 1
    assert results[0].ambiguous is True


def test_refund_already_linked_skipped():
    purchase = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 10))
    refund = FakeTxn(uuid4(), Decimal("500"), date(2025, 1, 15), linked_transaction_id=purchase.id)
    results = find_refund_matches([refund], [purchase])
    assert len(results) == 0
