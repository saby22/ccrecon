import re

TRANSACTION_KEYWORDS = [
    r'\bspent\b', r'\bdebited\b', r'\bcredited\b', r'\bcharged\b',
    r'\btransaction\b', r'\bpurchase\b', r'\brefund\b', r'\breversed\b',
    r'\bEMI\b', r'\bpayment\b', r'\bwithdraw', r'\btransfer\b',
]
AMOUNT_PATTERNS = [
    r'Rs\.?\s*[\d,]+\.?\d*',
    r'INR\s*[\d,]+\.?\d*',
    r'₹\s*[\d,]+\.?\d*',
]
CARD_PATTERNS = [
    r'XX\d{4}',
    r'x{2}\d{4}',
    r'ending\s+\d{4}',
    r'\*{4}\d{4}',
    r'\*{2}\d{4}',
]
EXCLUDE_PATTERNS = [
    r'\bOTP\b',
    r'\bpassword\b',
    r'\bPIN\b',
    r'\bCVV\b',
    r'\bverification\b',
    r'\bverify\b',
]


def is_likely_transaction(text: str) -> bool:
    """
    Regex-based pre-filter. Runs before any LLM call.
    Returns False for OTPs, promos, and non-transaction SMS.
    """
    for pat in EXCLUDE_PATTERNS:
        if re.search(pat, text, re.IGNORECASE):
            return False

    has_keyword = any(re.search(kw, text, re.IGNORECASE) for kw in TRANSACTION_KEYWORDS)
    has_amount = any(re.search(ap, text) for ap in AMOUNT_PATTERNS)
    has_card = any(re.search(cp, text, re.IGNORECASE) for cp in CARD_PATTERNS)

    return (has_keyword and has_amount) or (has_amount and has_card)
