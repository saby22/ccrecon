"""LLM integration tests using MockLLMClient — no real API calls."""

from datetime import date
from decimal import Decimal

import pytest

from app.integrations.llm import MockLLMClient, NormalizedMerchant, ParsedSMS, StatementParseResult, ParsedStatementLine


async def test_mock_parse_sms_returns_configured_result():
    expected = ParsedSMS(
        amount=Decimal("500"), card_last4="1234", merchant_name="SWIGGY",
        transaction_type="debit", transaction_date=date(2025, 1, 15),
        confidence=0.95, is_transaction=True,
    )
    client = MockLLMClient(sms_result=expected)
    result = await client.parse_sms("HDFC: Rs.500 at SWIGGY XX1234", "HDFC")
    assert result is not None
    assert result.amount == Decimal("500")
    assert result.card_last4 == "1234"


async def test_mock_parse_sms_returns_none_for_non_transaction():
    client = MockLLMClient(sms_result=None)
    result = await client.parse_sms("Your OTP is 123456", "HDFC")
    assert result is None


async def test_mock_normalize_merchant_returns_result():
    expected = NormalizedMerchant(merchant_clean="Swiggy", category="food")
    client = MockLLMClient(merchant_result=expected)
    result = await client.normalize_merchant("BUNDL TECHNOLOGIES SWIGGY")
    assert result.merchant_clean == "Swiggy"
    assert result.category == "food"


async def test_mock_parse_statement_returns_lines():
    lines = [
        ParsedStatementLine(
            transaction_date=date(2025, 1, 15), merchant_raw="AMAZON",
            amount=Decimal("500"), transaction_type="debit", is_bank_charge=False, confidence=0.9,
        )
    ]
    expected = StatementParseResult(transactions=lines, total_amount_due=Decimal("12000"))
    client = MockLLMClient(statement_result=expected)
    result = await client.parse_statement("statement text", "HDFC")
    assert len(result.transactions) == 1
    assert result.total_amount_due == Decimal("12000")
