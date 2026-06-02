"""Reconciliation activities — query → domain → command."""

import uuid
from dataclasses import dataclass
from datetime import date

from temporalio import activity

from app.commands.transaction_commands import MatchInput, TransactionCommands
from app.database import get_session
from app.domain.matching import exact_match, fuzzy_date_match
from app.domain.refund_linking import find_refund_matches
from app.models.transaction import ReconciliationStatus, TransactionType
from app.observability.logging import logger
from app.observability.metrics import reconciliation_matches_total
from app.queries.transaction_queries import TransactionQueries


@activity.defn
async def list_cards_with_pending() -> list[dict]:
    """Returns all (card_id, month_str) pairs that have unmatched transactions."""
    async with get_session() as session:
        pairs = await TransactionQueries(session).cards_with_pending()
    return [{"card_id": str(card_id), "month_str": month_str} for card_id, month_str in pairs]


@activity.defn
async def load_transaction_sets(card_id: str, month_str: str) -> dict:
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        q = TransactionQueries(session)
        alerts = await q.unmatched_by_card(uuid.UUID(card_id), m, source="alert")
        statements = await q.unmatched_by_card(uuid.UUID(card_id), m, source="statement")
    return {
        "alert_ids": [str(a.id) for a in alerts],
        "statement_ids": [str(s.id) for s in statements],
        "bank_charge_ids": [str(s.id) for s in statements if s.is_bank_charge],
    }


@activity.defn
async def separate_bank_charges(card_id: str, month_str: str) -> int:
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        async with session.begin():
            q = TransactionQueries(session)
            cmd = TransactionCommands(session)
            stmts = await q.unmatched_by_card(uuid.UUID(card_id), m, source="statement")
            charges = [s for s in stmts if s.is_bank_charge]
            ids = [s.id for s in charges]
            if ids:
                await cmd.bulk_set_status(ids, ReconciliationStatus.matched)
            return len(charges)


@activity.defn
async def pass1_exact_match(card_id: str, month_str: str) -> int:
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        async with session.begin():
            q = TransactionQueries(session)
            cmd = TransactionCommands(session)
            alerts = await q.unmatched_by_card(uuid.UUID(card_id), m, source="alert")
            statements = await q.unmatched_by_card(uuid.UUID(card_id), m, source="statement")
            statements = [s for s in statements if not s.is_bank_charge]

            candidates = exact_match(alerts, statements)
            for c in candidates:
                await cmd.match(MatchInput(statement_id=c.statement_id, alert_id=c.alert_id, confidence=c.confidence))

            reconciliation_matches_total.labels(pass_name="exact").inc(len(candidates))
            logger.info("reconcile_pass1", matches=len(candidates), card_id=card_id)
            return len(candidates)


@activity.defn
async def pass2_fuzzy_date_match(card_id: str, month_str: str) -> int:
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        async with session.begin():
            q = TransactionQueries(session)
            cmd = TransactionCommands(session)
            alerts = await q.unmatched_by_card(uuid.UUID(card_id), m, source="alert")
            statements = await q.unmatched_by_card(uuid.UUID(card_id), m, source="statement")
            statements = [s for s in statements if not s.is_bank_charge]

            candidates = fuzzy_date_match(alerts, statements)
            for c in candidates:
                await cmd.match(MatchInput(statement_id=c.statement_id, alert_id=c.alert_id, confidence=c.confidence))
                if c.confidence < 0.85:
                    await cmd.set_needs_review(c.statement_id, True)
                    await cmd.set_needs_review(c.alert_id, True)

            reconciliation_matches_total.labels(pass_name="fuzzy_date").inc(len(candidates))
            return len(candidates)


@activity.defn
async def pass3_ai_merchant_match(card_id: str, month_str: str) -> int:
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        async with session.begin():
            q = TransactionQueries(session)
            from app.queries.merchant_queries import MerchantQueries
            cmd = TransactionCommands(session)
            alerts = await q.unmatched_by_card(uuid.UUID(card_id), m, source="alert")
            statements = await q.unmatched_by_card(uuid.UUID(card_id), m, source="statement")
            statements = [s for s in statements if not s.is_bank_charge]

            mq = MerchantQueries(session)
            matched = 0

            for s in statements:
                same_amt_alerts = [a for a in alerts if a.amount == s.amount and not a.matched_transaction_id]
                if not same_amt_alerts:
                    continue

                for a in same_amt_alerts:
                    s_alias = await mq.get_alias(s.merchant_raw)
                    a_alias = await mq.get_alias(a.merchant_raw)
                    s_clean = s_alias.merchant_clean if s_alias else s.merchant_clean
                    a_clean = a_alias.merchant_clean if a_alias else a.merchant_clean

                    if s_clean and a_clean and s_clean.lower() == a_clean.lower():
                        await cmd.match(MatchInput(statement_id=s.id, alert_id=a.id, confidence=0.9))
                        reconciliation_matches_total.labels(pass_name="alias_cache").inc()
                        matched += 1
                        break
                else:
                    # Batch LLM
                    pairs = [(s.merchant_raw, a.merchant_raw) for a in same_amt_alerts]
                    from app.integrations.llm import LiteLLMClient
                    results = await LiteLLMClient().match_merchants(pairs)
                    for a, res in zip(same_amt_alerts, results):
                        if res.match and res.confidence >= 0.5:
                            await cmd.match(MatchInput(statement_id=s.id, alert_id=a.id, confidence=res.confidence))
                            if res.confidence < 0.85:
                                await cmd.set_needs_review(s.id, True)
                                await cmd.set_needs_review(a.id, True)
                            reconciliation_matches_total.labels(pass_name="ai_merchant").inc()
                            matched += 1
                            break

            return matched


@activity.defn
async def link_refunds(card_id: str, month_str: str) -> int:
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        async with session.begin():
            q = TransactionQueries(session)
            cmd = TransactionCommands(session)
            all_txns = await q.by_card(uuid.UUID(card_id), m)

            refund_types = {TransactionType.refund, TransactionType.credit, TransactionType.reversal}
            refunds = [t for t in all_txns if t.transaction_type in refund_types]
            purchases = [t for t in all_txns if t.transaction_type == TransactionType.debit]

            matches = find_refund_matches(refunds, purchases)
            for match in matches:
                await cmd.link_refund(match.refund_id, match.purchase_id)
                if match.ambiguous:
                    await cmd.set_needs_review(match.refund_id, True)

            return len(matches)


@activity.defn
async def bucket_remaining(card_id: str, month_str: str) -> dict:
    m = date.fromisoformat(month_str)
    async with get_session() as session:
        async with session.begin():
            q = TransactionQueries(session)
            cmd = TransactionCommands(session)
            alerts = await q.unmatched_by_card(uuid.UUID(card_id), m, source="alert")
            statements = await q.unmatched_by_card(uuid.UUID(card_id), m, source="statement")

            stmt_only = [s.id for s in statements if not s.is_bank_charge]
            sms_only = [a.id for a in alerts]

            if stmt_only:
                await cmd.bulk_set_status(stmt_only, ReconciliationStatus.statement_only)
            if sms_only:
                await cmd.bulk_set_status(sms_only, ReconciliationStatus.sms_only)

            return {"statement_only": len(stmt_only), "sms_only": len(sms_only)}
