from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID


@dataclass
class OwnershipDecision:
    method: str  # "bank_charge" | "refund_inherit" | "rule" | "recurring" | "needs_review"
    owner_id: UUID | None
    split_type: str | None
    needs_review: bool
    reason: str | None


def evaluate_chain(
    txn,
    card,
    linked_purchase,
    rule,
    recurring_applied: bool,
) -> OwnershipDecision:
    """
    Pure decision function. No DB access. Returns what SHOULD happen.

    txn: has .is_bank_charge, .linked_transaction_id, .amount, .merchant_clean
    card: has .owner_id
    linked_purchase: Transaction or None
    rule: OwnershipRule or None — has .default_owner_id, .default_split_type,
          .is_recurring, .expected_amount, .amount_tolerance
    recurring_applied: bool — whether this recurring rule already fired this month
    """
    # 1. Bank charge
    if txn.is_bank_charge:
        return OwnershipDecision(
            method="bank_charge",
            owner_id=card.owner_id,
            split_type="full",
            needs_review=False,
            reason=None,
        )

    # 2. Linked refund
    if txn.linked_transaction_id and linked_purchase:
        if linked_purchase.owner_id:
            return OwnershipDecision(
                method="refund_inherit",
                owner_id=linked_purchase.owner_id,
                split_type=linked_purchase.split_type,
                needs_review=False,
                reason=None,
            )
        # Purchase unattributed → both need review
        return OwnershipDecision(
            method="needs_review",
            owner_id=None,
            split_type=None,
            needs_review=True,
            reason="Linked purchase not yet attributed",
        )

    # 3 & 4. Rule lookup
    if rule:
        if rule.is_recurring and rule.expected_amount is not None:
            tolerance = rule.amount_tolerance or Decimal("0.10")
            diff_ratio = abs(txn.amount - rule.expected_amount) / rule.expected_amount
            if diff_ratio > tolerance:
                return OwnershipDecision(
                    method="needs_review",
                    owner_id=None,
                    split_type=None,
                    needs_review=True,
                    reason=f"Rule expects ₹{rule.expected_amount}, charge is ₹{txn.amount}",
                )
            if recurring_applied:
                return OwnershipDecision(
                    method="needs_review",
                    owner_id=None,
                    split_type=None,
                    needs_review=True,
                    reason="Possible duplicate recurring charge this month",
                )
            return OwnershipDecision(
                method="recurring",
                owner_id=rule.default_owner_id,
                split_type=rule.default_split_type,
                needs_review=False,
                reason=None,
            )

        return OwnershipDecision(
            method="rule",
            owner_id=rule.default_owner_id,
            split_type=rule.default_split_type,
            needs_review=False,
            reason=None,
        )

    # 5. No rule
    return OwnershipDecision(
        method="needs_review",
        owner_id=None,
        split_type=None,
        needs_review=True,
        reason=None,
    )
