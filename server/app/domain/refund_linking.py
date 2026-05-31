from dataclasses import dataclass
from uuid import UUID


@dataclass
class RefundMatch:
    refund_id: UUID
    purchase_id: UUID
    is_partial: bool
    ambiguous: bool


def find_refund_matches(refunds: list, purchases: list) -> list[RefundMatch]:
    """
    Link refund transactions to their originating purchases.
    Rules:
    - Same/similar merchant_clean (exact first, then substring)
    - Refund amount <= purchase amount
    - Refund date AFTER purchase date
    - Full refund: amounts equal. Partial: refund < purchase.
    """
    results: list[RefundMatch] = []
    matched_purchase_ids: set[UUID] = set()

    for refund in refunds:
        if refund.linked_transaction_id:
            continue

        candidates = []
        for p in purchases:
            if p.id in matched_purchase_ids:
                continue
            if refund.amount > p.amount:
                continue
            if refund.transaction_date <= p.transaction_date:
                continue

            r_clean = (refund.merchant_clean or refund.merchant_raw or "").lower()
            p_clean = (p.merchant_clean or p.merchant_raw or "").lower()
            if not r_clean or not p_clean:
                continue

            # Exact match preferred, then substring
            score = 0
            if r_clean == p_clean:
                score = 2
            elif r_clean in p_clean or p_clean in r_clean:
                score = 1

            if score > 0:
                candidates.append((p, score))

        if not candidates:
            continue

        # Sort: highest score, then exact amount match, then closest date
        candidates.sort(key=lambda x: (
            -x[1],
            0 if x[0].amount == refund.amount else 1,
            abs((refund.transaction_date - x[0].transaction_date).days),
        ))

        winner = candidates[0][0]
        is_partial = refund.amount < winner.amount
        ambiguous = len(candidates) > 1 and candidates[0][1] == candidates[1][1] and candidates[0][0].amount == candidates[1][0].amount

        results.append(RefundMatch(
            refund_id=refund.id,
            purchase_id=winner.id,
            is_partial=is_partial,
            ambiguous=ambiguous,
        ))
        matched_purchase_ids.add(winner.id)

    return results
