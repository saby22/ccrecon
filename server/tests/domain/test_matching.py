from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from uuid import uuid4

import pytest

from app.domain.matching import exact_match, fuzzy_date_match, score_confidence


@dataclass
class FakeTxn:
    id: object
    amount: Decimal
    transaction_date: date
    merchant_raw: str = "AMAZON"
    merchant_clean: str = "Amazon"
    matched_transaction_id: object = None
    needs_review: bool = False


def test_score_confidence_returns_09_for_one_day():
    assert score_confidence(1) == pytest.approx(0.9)


def test_score_confidence_returns_07_for_three_days():
    assert score_confidence(3) == pytest.approx(0.7)


def test_score_confidence_floor_at_05():
    assert score_confidence(6) == pytest.approx(0.5)


def test_reconcile_exact_match_links_both_rows():
    sms = FakeTxn(id=uuid4(), amount=Decimal("500"), transaction_date=date(2025, 1, 15))
    stmt = FakeTxn(id=uuid4(), amount=Decimal("500"), transaction_date=date(2025, 1, 15))

    results = exact_match([sms], [stmt])
    assert len(results) == 1
    assert results[0].statement_id == stmt.id
    assert results[0].alert_id == sms.id
    assert results[0].confidence == 1.0


def test_reconcile_exact_match_multiple_same_amount_resolves():
    sms1 = FakeTxn(id=uuid4(), amount=Decimal("486"), transaction_date=date(2025, 1, 15), merchant_raw="SWIGGY")
    sms2 = FakeTxn(id=uuid4(), amount=Decimal("486"), transaction_date=date(2025, 1, 15), merchant_raw="SWIGGY")
    stmt = FakeTxn(id=uuid4(), amount=Decimal("486"), transaction_date=date(2025, 1, 15), merchant_raw="SWIGGY FOOD")

    results = exact_match([sms1, sms2], [stmt])
    assert len(results) == 1
    # One should be flagged needs_review
    flagged = [t for t in [sms1, sms2] if t.needs_review]
    assert len(flagged) == 1


def test_reconcile_exact_match_no_candidate_skips():
    sms = FakeTxn(id=uuid4(), amount=Decimal("500"), transaction_date=date(2025, 1, 15))
    stmt = FakeTxn(id=uuid4(), amount=Decimal("999"), transaction_date=date(2025, 1, 15))

    results = exact_match([sms], [stmt])
    assert len(results) == 0


def test_reconcile_fuzzy_date_plus_one_day_confidence_09():
    sms = FakeTxn(id=uuid4(), amount=Decimal("350"), transaction_date=date(2025, 1, 15))
    stmt = FakeTxn(id=uuid4(), amount=Decimal("350"), transaction_date=date(2025, 1, 16))

    results = fuzzy_date_match([sms], [stmt])
    assert len(results) == 1
    assert results[0].confidence == pytest.approx(0.9)


def test_reconcile_fuzzy_date_plus_three_days_confidence_07():
    sms = FakeTxn(id=uuid4(), amount=Decimal("200"), transaction_date=date(2025, 1, 10))
    stmt = FakeTxn(id=uuid4(), amount=Decimal("200"), transaction_date=date(2025, 1, 13))

    results = fuzzy_date_match([sms], [stmt])
    assert len(results) == 1
    assert results[0].confidence == pytest.approx(0.7)


def test_reconcile_fuzzy_date_exact_same_day_skipped():
    """exact_match handles same-day; fuzzy_date_match should skip diff=0."""
    sms = FakeTxn(id=uuid4(), amount=Decimal("500"), transaction_date=date(2025, 1, 15))
    stmt = FakeTxn(id=uuid4(), amount=Decimal("500"), transaction_date=date(2025, 1, 15))

    results = fuzzy_date_match([sms], [stmt])
    assert len(results) == 0


def test_reconcile_fuzzy_date_beyond_three_days_no_match():
    sms = FakeTxn(id=uuid4(), amount=Decimal("100"), transaction_date=date(2025, 1, 1))
    stmt = FakeTxn(id=uuid4(), amount=Decimal("100"), transaction_date=date(2025, 1, 10))

    results = fuzzy_date_match([sms], [stmt])
    assert len(results) == 0
