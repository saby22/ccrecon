import pytest
from app.domain.keyword_filter import is_likely_transaction


def test_keyword_filter_passes_transaction():
    sms = "HDFC Bank: Rs.500.00 debited from a/c **1234 at AMAZON.IN on 15-01-25."
    assert is_likely_transaction(sms) is True


def test_keyword_filter_passes_credit():
    sms = "INR 1000.00 credited to your account XX5678 on 15-Jan-25."
    assert is_likely_transaction(sms) is True


def test_keyword_filter_rejects_otp():
    sms = "Your OTP for HDFC Bank transaction is 123456. Do not share."
    assert is_likely_transaction(sms) is False


def test_keyword_filter_rejects_pin():
    sms = "Please do not share your PIN or password with anyone."
    assert is_likely_transaction(sms) is False


def test_keyword_filter_rejects_promo():
    sms = "Exciting offers on HDFC credit cards! Apply now at hdfc.com"
    assert is_likely_transaction(sms) is False


def test_keyword_filter_rejects_verification():
    sms = "Your verification code is 456789. Valid for 10 minutes."
    assert is_likely_transaction(sms) is False


def test_keyword_filter_passes_amount_and_card():
    sms = "Rs.486 at SWIGGY XX4521 on 12-May-25"
    assert is_likely_transaction(sms) is True


def test_keyword_filter_rejects_text_without_amount():
    sms = "Your credit card statement is ready. Please login to view."
    assert is_likely_transaction(sms) is False


def test_keyword_filter_passes_inr_notation():
    sms = "INR 1200.00 spent on Credit Card XX5678 at SWIGGY on 15-Jan-25."
    assert is_likely_transaction(sms) is True


def test_keyword_filter_passes_rupee_symbol():
    sms = "₹300.00 debited from your account **9012 at UBER"
    assert is_likely_transaction(sms) is True
