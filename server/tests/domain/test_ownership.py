from dataclasses import dataclass
from decimal import Decimal
from uuid import uuid4

import pytest

from app.domain.ownership import OwnershipDecision, evaluate_chain


CARD_OWNER = uuid4()
RULE_OWNER = uuid4()


@dataclass
class FakeTxn:
    id: object = None
    amount: Decimal = Decimal("500")
    merchant_clean: str = "Swiggy"
    is_bank_charge: bool = False
    linked_transaction_id: object = None
    split_type: str = "full"
    owner_id: object = None

    def __post_init__(self):
        if self.id is None:
            self.id = uuid4()


@dataclass
class FakeCard:
    owner_id: object = CARD_OWNER


@dataclass
class FakeRule:
    default_owner_id: object = RULE_OWNER
    default_split_type: str = "full"
    is_recurring: bool = False
    expected_amount: Decimal | None = None
    amount_tolerance: Decimal = Decimal("0.10")


def test_ownership_bank_charge_auto_assigned():
    txn = FakeTxn(is_bank_charge=True)
    decision = evaluate_chain(txn, FakeCard(), None, None, False)
    assert decision.method == "bank_charge"
    assert decision.owner_id == CARD_OWNER
    assert decision.needs_review is False


def test_ownership_linked_refund_inherits_owner():
    purchase = FakeTxn(owner_id=RULE_OWNER, split_type="full")
    refund = FakeTxn(linked_transaction_id=purchase.id)
    decision = evaluate_chain(refund, FakeCard(), purchase, None, False)
    assert decision.method == "refund_inherit"
    assert decision.owner_id == RULE_OWNER


def test_ownership_linked_refund_unattributed_purchase_stays_null():
    purchase = FakeTxn(owner_id=None)
    refund = FakeTxn(linked_transaction_id=purchase.id)
    decision = evaluate_chain(refund, FakeCard(), purchase, None, False)
    assert decision.method == "needs_review"
    assert decision.owner_id is None


def test_ownership_rule_applied_exact_match():
    txn = FakeTxn()
    decision = evaluate_chain(txn, FakeCard(), None, FakeRule(), False)
    assert decision.method == "rule"
    assert decision.owner_id == RULE_OWNER
    assert decision.needs_review is False


def test_ownership_no_rule_flags_review():
    txn = FakeTxn()
    decision = evaluate_chain(txn, FakeCard(), None, None, False)
    assert decision.method == "needs_review"
    assert decision.owner_id is None
    assert decision.needs_review is True


def test_ownership_recurring_within_tolerance_accepted():
    rule = FakeRule(is_recurring=True, expected_amount=Decimal("500"), amount_tolerance=Decimal("0.10"))
    txn = FakeTxn(amount=Decimal("495"))
    decision = evaluate_chain(txn, FakeCard(), None, rule, False)
    assert decision.method == "recurring"
    assert decision.needs_review is False


def test_ownership_recurring_outside_tolerance_flagged():
    rule = FakeRule(is_recurring=True, expected_amount=Decimal("130"), amount_tolerance=Decimal("0.10"))
    txn = FakeTxn(amount=Decimal("2500"))
    decision = evaluate_chain(txn, FakeCard(), None, rule, False)
    assert decision.method == "needs_review"
    assert "2500" in decision.reason


def test_ownership_recurring_duplicate_same_month_flagged():
    rule = FakeRule(is_recurring=True, expected_amount=Decimal("500"), amount_tolerance=Decimal("0.10"))
    txn = FakeTxn(amount=Decimal("500"))
    decision = evaluate_chain(txn, FakeCard(), None, rule, recurring_applied=True)
    assert decision.method == "needs_review"
    assert "duplicate" in decision.reason.lower()
