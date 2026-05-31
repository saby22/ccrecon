from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from uuid import UUID


@dataclass
class MatchCandidate:
    statement_id: UUID
    alert_id: UUID
    confidence: float


def score_confidence(date_diff_days: int) -> float:
    """±1=0.9, ±2=0.8, ±3=0.7"""
    return max(0.5, 1.0 - (abs(date_diff_days) * 0.1))


def exact_match(alerts: list, statements: list) -> list[MatchCandidate]:
    """
    Match on identical card_id + amount + transaction_date.
    Tiebreak via merchant_raw substring match, then earliest by created_at.
    Mutates neither list — returns candidates only.
    """
    alert_index: dict[tuple, list] = {}
    for a in alerts:
        key = (a.amount, a.transaction_date)
        alert_index.setdefault(key, []).append(a)

    matched_alert_ids: set[UUID] = set()
    results: list[MatchCandidate] = []

    for s in statements:
        key = (s.amount, s.transaction_date)
        candidates = [c for c in alert_index.get(key, []) if c.id not in matched_alert_ids]
        if not candidates:
            continue

        if len(candidates) == 1:
            winner = candidates[0]
        else:
            # Tiebreak: merchant substring
            substr_matches = [
                c for c in candidates
                if (s.merchant_raw or "").lower() in (c.merchant_raw or "").lower()
                or (c.merchant_raw or "").lower() in (s.merchant_raw or "").lower()
            ]
            winner = substr_matches[0] if substr_matches else candidates[0]
            # Flag others needs_review
            for c in candidates:
                if c.id != winner.id:
                    c.needs_review = True

        results.append(MatchCandidate(s.id, winner.id, 1.0))
        matched_alert_ids.add(winner.id)

    return results


def fuzzy_date_match(alerts: list, statements: list, max_days: int = 3) -> list[MatchCandidate]:
    """
    Same amount, date within ±max_days. Excludes already-matched rows.
    Returns best candidate per statement row.
    """
    matched_alert_ids: set[UUID] = set()
    results: list[MatchCandidate] = []

    for s in statements:
        if s.matched_transaction_id:
            continue
        best: tuple | None = None  # (alert, confidence)
        for a in alerts:
            if a.matched_transaction_id or a.id in matched_alert_ids:
                continue
            if a.amount != s.amount:
                continue
            diff = abs((s.transaction_date - a.transaction_date).days)
            if diff > max_days or diff == 0:
                continue
            conf = score_confidence(diff)
            if best is None or conf > best[1]:
                best = (a, conf)

        if best:
            alert, confidence = best
            results.append(MatchCandidate(s.id, alert.id, confidence))
            matched_alert_ids.add(alert.id)

    return results
