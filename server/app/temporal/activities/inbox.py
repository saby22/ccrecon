import uuid
from dataclasses import dataclass
from datetime import date
from decimal import Decimal

from temporalio import activity

from app.database import get_session


# ── Result dataclasses (JSON-serialisable for Temporal) ───────────────────────

@dataclass
class CardResult:
    card_id: str | None       # None → orphan (no matching card found)
    card_owner_id: str | None
    card_digits: str | None    # extracted by LLM even when no card matched
    found: bool


@dataclass
class ParseAndIdentifyResult:
    parsed: dict | None       # None → not a transaction (filtered)
    card: CardResult


@dataclass
class SaveTransactionResult:
    transaction_id: str | None
    was_duplicate: bool
    was_orphan: bool


# ── Activities ────────────────────────────────────────────────────────────────

@activity.defn
async def update_inbox_status(
    inbox_id: str, status: str, workflow_id: str | None = None, error: str | None = None
) -> None:
    async with get_session() as session:
        async with session.begin():
            from app.commands.inbox_commands import InboxCommands
            await InboxCommands(session).update_inbox_status(
                uuid.UUID(inbox_id), status, workflow_id=workflow_id, error=error
            )


@activity.defn
async def parse_and_identify_card(
    sms_body: str, sender: str, person_id: str | None = None
) -> ParseAndIdentifyResult:
    """Single LLM call: parse SMS + identify card. Scoped to person's cards when device is registered."""
    async with get_session() as session:
        from app.queries.card_queries import CardQueries
        cards = await CardQueries(session).all_active()
        if person_id:
            cards = [c for c in cards if str(c.owner_id) == person_id]
        card_dicts = [
            {"id": str(c.id), "name": c.card_name, "last4": c.last_digits,
             "alias": c.alias, "owner_id": str(c.owner_id)}
            for c in cards
        ]

    from app.integrations.llm import LiteLLMClient
    result = await LiteLLMClient().parse_and_identify(sms_body, sender, card_dicts)

    no_card = CardResult(card_id=None, card_owner_id=None, card_digits=None, found=False)

    if not result.is_transaction:
        return ParseAndIdentifyResult(parsed=None, card=no_card)

    _BANK_CHARGE_TYPES = {"fee", "interest", "annual_fee", "gst", "reward_redemption"}
    parsed = {
        "amount": str(result.amount),
        "card_digits": result.card_digits,
        "merchant_name": result.merchant_name,
        "transaction_type": result.transaction_type,
        "transaction_date": result.transaction_date.isoformat(),
        "currency": result.currency,
        "confidence": result.confidence,
        "notes": result.notes,
        "raw_body": sms_body,
        "is_bank_charge": result.transaction_type in _BANK_CHARGE_TYPES,
    }

    card_result = CardResult(card_id=None, card_owner_id=None, card_digits=result.card_digits or None, found=False)
    if result.card_id:
        matched = next((c for c in card_dicts if c["id"] == result.card_id), None)
        if matched:
            card_result = CardResult(
                card_id=matched["id"],
                card_owner_id=matched["owner_id"],
                card_digits=matched["last4"],
                found=True,
            )

    return ParseAndIdentifyResult(parsed=parsed, card=card_result)


@activity.defn
async def save_transaction(
    parsed: dict,
    merchant: dict,
    card_result: CardResult,
    source: str,
    inbox_id: str,
) -> SaveTransactionResult:
    async with get_session() as session:
        async with session.begin():
            from app.commands.transaction_commands import CreateTransactionInput, TransactionCommands
            result = await TransactionCommands(session).create(CreateTransactionInput(
                card_id=uuid.UUID(card_result.card_id) if card_result.card_id else None,
                card_digits_raw=card_result.card_digits if not card_result.card_id else None,
                owner_id=uuid.UUID(card_result.card_owner_id) if card_result.card_owner_id else None,
                amount=Decimal(str(parsed["amount"])),
                merchant_raw=parsed["merchant_name"],
                merchant_clean=merchant.get("merchant_clean"),
                category=merchant.get("category"),
                transaction_date=date.fromisoformat(parsed["transaction_date"]),
                transaction_type=parsed["transaction_type"],
                source=source,
                raw_text=parsed.get("raw_body") or parsed.get("merchant_name", ""),
                confidence_score=float(parsed.get("confidence", 1.0)),
                needs_review=float(parsed.get("confidence", 1.0)) < 0.5,
                is_bank_charge=bool(parsed.get("is_bank_charge", False)),
                inbox_id=uuid.UUID(inbox_id),
            ))
            return SaveTransactionResult(
                transaction_id=str(result.transaction_id) if result.transaction_id else None,
                was_duplicate=result.was_duplicate,
                was_orphan=not card_result.card_id,
            )
