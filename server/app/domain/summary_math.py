from dataclasses import dataclass
from decimal import Decimal
from uuid import UUID


@dataclass
class SummaryTotals:
    total_purchases: Decimal
    total_refunds: Decimal
    total_bank_charges: Decimal
    total_rewards: Decimal
    total_billed: Decimal


@dataclass
class OwnershipBreakdown:
    amount_self: Decimal
    amount_others: Decimal
    amount_shared_self_portion: Decimal
    you_pay: Decimal


_DEBIT_TYPES = {"debit"}
_REFUND_TYPES = {"refund", "credit", "reversal"}
_REWARD_TYPES = {"reward_redemption"}


def compute_totals(transactions: list) -> SummaryTotals:
    """
    Pure aggregation. Excludes orphaned and disputed transactions.
    transactions: list of Transaction ORM objects or any object with .transaction_type,
                  .is_bank_charge, .amount, .reconciliation_status
    """
    purchases = Decimal("0")
    refunds = Decimal("0")
    charges = Decimal("0")
    rewards = Decimal("0")

    for t in transactions:
        status = t.reconciliation_status if hasattr(t, "reconciliation_status") else t.get("reconciliation_status")
        if str(status) in ("orphaned", "disputed"):
            continue
        ttype = str(t.transaction_type) if hasattr(t, "transaction_type") else t.get("transaction_type")
        amount = t.amount if hasattr(t, "amount") else t.get("amount")
        is_bank_charge = t.is_bank_charge if hasattr(t, "is_bank_charge") else t.get("is_bank_charge", False)

        if ttype in _DEBIT_TYPES and not is_bank_charge:
            purchases += amount
        elif ttype in _REFUND_TYPES:
            refunds += amount
        elif is_bank_charge and ttype not in _REWARD_TYPES:
            charges += amount
        elif ttype in _REWARD_TYPES:
            rewards += amount

    total_billed = purchases - refunds + charges - rewards
    return SummaryTotals(
        total_purchases=purchases,
        total_refunds=refunds,
        total_bank_charges=charges,
        total_rewards=rewards,
        total_billed=total_billed,
    )


def compute_ownership_breakdown(
    transactions: list,
    splits: dict[UUID, list],
    card_owner_id: UUID,
    total_bank_charges: Decimal,
    total_rewards: Decimal,
) -> OwnershipBreakdown:
    """
    splits: {transaction_id: [{"family_member_id": uuid, "amount": Decimal}]}
    """
    amount_self = Decimal("0")
    amount_others = Decimal("0")
    amount_shared_self = Decimal("0")

    for t in transactions:
        status = str(t.reconciliation_status if hasattr(t, "reconciliation_status") else t.get("reconciliation_status", ""))
        if status in ("orphaned", "disputed"):
            continue

        split_type = str(t.split_type if hasattr(t, "split_type") else t.get("split_type", "full") or "full")
        owner_id = t.owner_id if hasattr(t, "owner_id") else t.get("owner_id")
        txn_id = t.id if hasattr(t, "id") else t.get("id")
        amount = t.amount if hasattr(t, "amount") else t.get("amount", Decimal("0"))
        is_bank_charge = t.is_bank_charge if hasattr(t, "is_bank_charge") else t.get("is_bank_charge", False)

        if is_bank_charge:
            continue  # handled separately

        if split_type == "full":
            if owner_id == card_owner_id:
                amount_self += amount
            elif owner_id is not None:
                amount_others += amount
        elif split_type == "shared":
            txn_splits = splits.get(txn_id, [])
            for sp in txn_splits:
                sp_member = sp["family_member_id"] if isinstance(sp, dict) else sp.family_member_id
                sp_amount = sp["amount"] if isinstance(sp, dict) else sp.amount
                if sp_member == card_owner_id:
                    amount_shared_self += sp_amount

    you_pay = amount_self + amount_shared_self + total_bank_charges - total_rewards
    return OwnershipBreakdown(
        amount_self=amount_self,
        amount_others=amount_others,
        amount_shared_self_portion=amount_shared_self,
        you_pay=you_pay,
    )
