"""seed Indian banks and common SMS sender IDs

Revision ID: 0004
Revises: 0003
Create Date: 2026-06-02
"""

import uuid

import sqlalchemy as sa
from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None

# (short_name, full_name, sender_ids[])
_BANKS = [
    ("HDFC",     "HDFC Bank",              ["HDFCBK", "HDFCBN", "HDFCCC", "HDFC"]),
    ("ICICI",    "ICICI Bank",             ["ICICIB", "ICICIBK", "ICICIBANK", "ICICIN"]),
    ("SBI",      "State Bank of India",    ["SBIINB", "SBI", "SBIPSG", "SBYONO", "SMSALERT"]),
    ("AXIS",     "Axis Bank",              ["AXISBK", "AXIS", "AXISBN", "AXISBANKLTD"]),
    ("KOTAK",    "Kotak Mahindra Bank",    ["KOTAK", "KOTAKB", "KTKBK", "KMBANK"]),
    ("PNB",      "Punjab National Bank",   ["PNBSMS", "PNB", "PNBALERT"]),
    ("BOB",      "Bank of Baroda",         ["BOBSMS", "BOB", "BARODAB"]),
    ("CANARA",   "Canara Bank",            ["CANBNK", "CANARA", "CANARABANK"]),
    ("YES",      "Yes Bank",               ["YESBK", "YESBNK", "YESBANK"]),
    ("INDUSIND", "IndusInd Bank",          ["INDBNK", "INDUSL", "INDUSIND"]),
    ("IDFC",     "IDFC First Bank",        ["IDFCBK", "IDFC", "IDFCFST"]),
    ("FEDERAL",  "Federal Bank",           ["FEDBK", "FEDBNK", "FEDERAL"]),
    ("RBL",      "RBL Bank",               ["RBLBNK", "RBL", "RBLBANK"]),
    ("UNION",    "Union Bank of India",    ["UNIONB", "UBISMS", "UNIONBK"]),
    ("BOI",      "Bank of India",          ["BOISBI", "BOI", "BANKOFINDIA"]),
    ("IOB",      "Indian Overseas Bank",   ["IOBSMS", "IOB"]),
    ("CBI",      "Central Bank of India",  ["CENTBK", "CBI", "CENTBANK"]),
    ("UCO",      "UCO Bank",               ["UCOBSM", "UCO", "UCOBANK"]),
    ("SYNDI",    "Syndicate Bank",         ["SYNDIC", "SYNDBK"]),
    ("HSBC",     "HSBC Bank",              ["HSBC", "HSBCBK", "HSBCIN"]),
    ("AMEX",     "American Express",       ["AMEXIN", "AMEX"]),
    ("CITIBANK", "Citibank",               ["CITIBN", "CITI", "CITIBANK"]),
    ("SC",       "Standard Chartered",     ["SCBANK", "SCBBNK", "STANCH"]),
    ("DBS",      "DBS Bank",               ["DBSBNK", "DBS", "DIGIBANK"]),
    ("AU",       "AU Small Finance Bank",  ["AUSFBL", "AUBANK", "AU"]),
    ("UJJIVAN",  "Ujjivan Small Finance Bank", ["UJJIVN", "UJJIVAN"]),
    ("AIRTEL",   "Airtel Payments Bank",   ["AIRBNK", "AIRTEL", "AIRTLB"]),
    ("PAYTM",    "Paytm Payments Bank",    ["PAYTMB", "PAYTM"]),
    ("JIOPAYM",  "Jio Payments Bank",      ["JIOPAY", "JIOBK"]),
]


def upgrade() -> None:
    for short_name, full_name, _ in _BANKS:
        op.execute(
            sa.text(
                "INSERT INTO banks (id, name, short_name) VALUES (:id, :name, :short_name) "
                "ON CONFLICT (short_name) DO NOTHING"
            ).bindparams(id=str(uuid.uuid4()), name=full_name, short_name=short_name)
        )


def downgrade() -> None:
    for short_name, _, _ in _BANKS:
        op.execute(
            sa.text("DELETE FROM banks WHERE short_name = :s AND id NOT IN "
                    "(SELECT DISTINCT bank_id FROM bank_sender_ids WHERE auto_learned = true)")
            .bindparams(s=short_name)
        )
