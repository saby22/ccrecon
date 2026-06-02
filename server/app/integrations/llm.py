from datetime import date
from decimal import Decimal
from typing import Literal, Protocol

import instructor
import litellm
from pydantic import BaseModel

from app.config import settings
from app.observability.metrics import llm_api_calls_total, llm_api_duration_seconds, llm_tokens_total
from app.observability.tracing import traced

# ── Response models (Instructor enforces these via JSON schema) ──

class ParsedSMS(BaseModel):
    amount: Decimal
    card_digits: str  # last 4 or 6 digits depending on what's in the SMS
    merchant_name: str
    transaction_type: Literal["debit", "credit", "refund", "fee", "interest",
                               "annual_fee", "reward_redemption", "gst", "emi", "reversal"]
    transaction_date: date
    currency: str = "INR"
    confidence: float
    is_transaction: bool
    notes: str | None = None


class CardIdentificationResult(BaseModel):
    card_id: str | None = None  # UUID of matched card, null if not found
    card_digits: str = ""        # digits extracted from SMS regardless of match
    confidence: float = 0.0


class ParsedSMSWithCard(BaseModel):
    """Unified parse + card identification result — one LLM call does both."""
    # Card identification
    card_id: str | None = None
    card_digits: str = ""
    card_match_confidence: float = 0.0
    # Transaction fields
    amount: Decimal
    merchant_name: str
    transaction_type: Literal["debit", "credit", "refund", "fee", "interest",
                               "annual_fee", "reward_redemption", "gst", "emi", "reversal"]
    transaction_date: date
    currency: str = "INR"
    confidence: float
    is_transaction: bool
    notes: str | None = None


class NormalizedMerchant(BaseModel):
    merchant_clean: str
    category: str
    sub_category: str | None = None
    is_recurring: bool = False


class MerchantMatchResult(BaseModel):
    pair_index: int
    match: bool
    confidence: float
    merchant_name: str | None = None


class MerchantMatchResponse(BaseModel):
    results: list[MerchantMatchResult]


class ParsedStatementLine(BaseModel):
    transaction_date: date
    posting_date: date | None = None
    merchant_raw: str
    amount: Decimal
    transaction_type: str
    is_bank_charge: bool
    confidence: float


class StatementParseResult(BaseModel):
    transactions: list[ParsedStatementLine]
    payment_due_date: date | None = None
    total_amount_due: Decimal | None = None
    minimum_amount_due: Decimal | None = None
    billing_period_start: date | None = None
    billing_period_end: date | None = None


# ── Protocol ──

class LLMClientProtocol(Protocol):
    async def parse_sms(self, raw_text: str, bank: str) -> ParsedSMS | None: ...
    async def parse_statement(self, text: str, bank_format: str) -> StatementParseResult: ...
    async def normalize_merchant(self, merchant_raw: str) -> NormalizedMerchant: ...
    async def match_merchants(self, pairs: list) -> list[MerchantMatchResult]: ...


# ── Prompts ──

SMS_PARSER_SYSTEM_PROMPT = """You parse credit card SMS transaction alerts into structured data.
Extract: amount (number, always positive), card_digits (last 4 or 6 digits of the card number as shown in the SMS — use exactly what appears),
merchant_name (as-is from SMS), transaction_type (debit/credit/refund/fee/interest/annual_fee/reward_redemption/gst/emi/reversal),
transaction_date (YYYY-MM-DD), currency (default INR), confidence (0-1), is_transaction (bool).
For international SMS, store currency and extract INR amount if available.
If not a transaction (OTP, promo, balance check) → is_transaction: false."""

CARD_IDENTIFICATION_PROMPT = """Identify which credit card a transaction SMS belongs to.
You are given a list of registered cards (id, name, last_digits — 4 or 6 digits, optional alias) and an SMS.
Return:
- card_id: UUID of the matching card (null if none match or digits not in SMS)
- card_digits: the digits extracted from the SMS (4 or 6 digits, empty string if not present)
- confidence: 0.0-1.0

Match primarily by card digits. Use card name/alias to disambiguate if multiple cards share the same digits.
If card digits are absent from SMS, return null for card_id."""

PARSE_AND_IDENTIFY_PROMPT = """You parse credit card SMS transaction alerts and identify which card the transaction belongs to.

You are given a list of registered cards (id, name, last_digits — 4 or 6 digits, optional alias) and an SMS.

Return all fields:
- card_id: UUID of the matching card (null if not found)
- card_digits: last 4 or 6 digits extracted from the SMS (empty string if not present)
- card_match_confidence: 0.0-1.0 confidence in card match
- amount: transaction amount, always positive
- merchant_name: merchant name exactly as in SMS
- transaction_type: debit/credit/refund/fee/interest/annual_fee/reward_redemption/gst/emi/reversal
- transaction_date: YYYY-MM-DD
- currency: currency code from SMS (default INR — detect from symbols: ₹=INR, $=USD, £=GBP, €=EUR, Bs.=VES etc.)
- confidence: overall parse confidence 0.0-1.0
- is_transaction: false for OTP, promo, balance inquiry, marketing messages
- notes: any extra context (optional)

Match card by digits first. Use card name/alias to disambiguate if multiple cards share digits.
Parse currency from SMS regardless of which card matched — the SMS is the source of truth."""

STATEMENT_PARSER_SYSTEM_PROMPT = """Parse credit card statement text into structured transaction lines.
Merge rows split across page boundaries. Extract INR billed amount for international transactions.
Tag is_bank_charge=true for: fees, interest, annual_fee, gst, reward_redemption.
EMI installments → transaction_type='emi'. Also extract statement metadata."""

MERCHANT_NORMALIZE_PROMPT = """Map a raw merchant name from an Indian bank transaction to a clean name and category.
Categories: food, transport, shopping, entertainment, utilities, healthcare, education,
travel, groceries, fuel, insurance, finance, other."""

MERCHANT_MATCH_PROMPT = """Determine if merchant name pairs refer to the same business.
For each pair, return match (bool) and confidence (0-1)."""


# ── Implementation ──

class LiteLLMClient:
    """
    All LLM calls use Instructor (structured Pydantic output) + LiteLLM (provider routing).
    Switch providers by changing LLM_MODEL in config (anthropic/..., gemini/..., ollama/...).
    """

    def __init__(self) -> None:
        self.model = settings.LLM_MODEL
        self.fallback_model = settings.LLM_FALLBACK_MODEL
        self.client = instructor.from_litellm(litellm.acompletion)
        litellm.set_verbose = False
        litellm.success_callback = [self._on_success]

    def _on_success(self, kwargs, completion_response, start_time, end_time):
        try:
            usage = completion_response.usage
            llm_tokens_total.labels(direction="input").inc(usage.prompt_tokens)
            llm_tokens_total.labels(direction="output").inc(usage.completion_tokens)
        except Exception:
            pass

    @traced("llm_call")
    async def _call(
        self,
        messages: list[dict],
        response_model: type[BaseModel],
        operation: str,
        model_override: str | None = None,
    ):
        model = model_override or self.model
        llm_api_calls_total.labels(operation=operation, status="started").inc()
        try:
            with llm_api_duration_seconds.labels(operation=operation).time():
                result = await self.client.chat.completions.create(
                    model=model,
                    messages=messages,
                    response_model=response_model,
                    max_retries=2,
                )
            llm_api_calls_total.labels(operation=operation, status="success").inc()
            return result
        except Exception as e:
            llm_api_calls_total.labels(operation=operation, status="error").inc()
            raise

    async def parse_and_identify(self, sms_body: str, sender: str, cards: list[dict]) -> ParsedSMSWithCard:
        cards_text = "\n".join(
            f"- id={c['id']} name={c['name']} last_digits={c['last4']}" +
            (f" alias={c['alias']}" if c.get("alias") else "")
            for c in cards
        ) if cards else "(no cards registered)"
        return await self._call(
            messages=[
                {"role": "system", "content": PARSE_AND_IDENTIFY_PROMPT},
                {"role": "user", "content": f"Registered cards:\n{cards_text}\n\nSender: {sender}\nSMS: {sms_body}"},
            ],
            response_model=ParsedSMSWithCard,
            operation="parse_and_identify",
        )

    async def identify_card(self, sms_body: str, sender: str, cards: list[dict]) -> CardIdentificationResult:
        if not cards:
            return CardIdentificationResult()
        cards_text = "\n".join(
            f"- id={c['id']} name={c['name']} last4={c['last4']}" +
            (f" alias={c['alias']}" if c.get("alias") else "")
            for c in cards
        )
        return await self._call(
            messages=[
                {"role": "system", "content": CARD_IDENTIFICATION_PROMPT},
                {"role": "user", "content": f"Registered cards:\n{cards_text}\n\nSender: {sender}\nSMS: {sms_body}"},
            ],
            response_model=CardIdentificationResult,
            operation="card_identify",
        )

    async def parse_sms(self, raw_text: str, sender: str, system_prompt: str | None = None) -> ParsedSMS | None:
        result: ParsedSMS = await self._call(
            messages=[
                {"role": "system", "content": system_prompt or SMS_PARSER_SYSTEM_PROMPT},
                {"role": "user", "content": f"Sender: {sender}\nSMS: {raw_text}"},
            ],
            response_model=ParsedSMS,
            operation="sms_parse",
        )
        return None if not result.is_transaction else result

    async def parse_statement(self, text: str, bank_format: str) -> StatementParseResult:
        model_override = settings.LLM_MODEL_STATEMENT
        return await self._call(
            messages=[
                {"role": "system", "content": STATEMENT_PARSER_SYSTEM_PROMPT},
                {"role": "user", "content": f"Bank: {bank_format}\n\n{text}"},
            ],
            response_model=StatementParseResult,
            operation="statement_parse",
            model_override=model_override,
        )

    async def normalize_merchant(self, merchant_raw: str) -> NormalizedMerchant:
        return await self._call(
            messages=[
                {"role": "system", "content": MERCHANT_NORMALIZE_PROMPT},
                {"role": "user", "content": merchant_raw},
            ],
            response_model=NormalizedMerchant,
            operation="merchant_normalize",
        )

    async def match_merchants(self, pairs: list) -> list[MerchantMatchResult]:
        pairs_text = "\n".join(f'Pair {i+1}: A="{p[0]}" B="{p[1]}"' for i, p in enumerate(pairs))
        response: MerchantMatchResponse = await self._call(
            messages=[
                {"role": "system", "content": MERCHANT_MATCH_PROMPT},
                {"role": "user", "content": pairs_text},
            ],
            response_model=MerchantMatchResponse,
            operation="merchant_match",
        )
        return response.results


# ── Mock for tests ──

class MockLLMClient:
    def __init__(
        self,
        sms_result: ParsedSMS | None = None,
        statement_result: StatementParseResult | None = None,
        merchant_result: NormalizedMerchant | None = None,
        match_results: list[MerchantMatchResult] | None = None,
    ) -> None:
        self._sms = sms_result
        self._statement = statement_result or StatementParseResult(transactions=[])
        self._merchant = merchant_result or NormalizedMerchant(merchant_clean="TestMerchant", category="other")
        self._matches = match_results or []

    async def parse_sms(self, raw_text: str, bank: str) -> ParsedSMS | None:
        return self._sms

    async def parse_statement(self, text: str, bank_format: str) -> StatementParseResult:
        return self._statement

    async def normalize_merchant(self, merchant_raw: str) -> NormalizedMerchant:
        return self._merchant

    async def match_merchants(self, pairs: list) -> list[MerchantMatchResult]:
        return self._matches
