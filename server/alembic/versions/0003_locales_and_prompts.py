"""locales, prompts, locale_id on processing_inbox

Revision ID: 0003
Revises: 0002
Create Date: 2026-06-02
"""

import uuid

import sqlalchemy as sa
from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None

# Seed data
_LOCALE_IN_ID = str(uuid.uuid4())

_PROMPTS = [
    {
        "key": "sms_parser",
        "prompt": (
            'You parse bank SMS transaction alerts into structured data.\n'
            'Extract: bank_name (full bank name — infer from sender code or SMS body),\n'
            'amount (number, always positive), card_last4 (4 digits), merchant_name (as-is),\n'
            'transaction_type (debit/credit/refund/fee/interest/annual_fee/reward_redemption/gst/emi/reversal),\n'
            'transaction_date (YYYY-MM-DD), currency (default {currency_code}), confidence (0-1), is_transaction (bool).\n'
            'For international SMS, store currency and extract {currency_code} amount if available.\n'
            'If not a transaction (OTP, promo, balance check) → is_transaction: false.'
        ),
    },
    {
        "key": "statement_parser",
        "prompt": (
            'Parse credit card statement text into structured transaction lines.\n'
            'Merge rows split across page boundaries. Extract {currency_code} billed amount for international transactions.\n'
            'Tag is_bank_charge=true for: fees, interest, annual_fee, gst, reward_redemption.\n'
            'EMI installments → transaction_type=\'emi\'. Also extract statement metadata.'
        ),
    },
    {
        "key": "merchant_normalize",
        "prompt": (
            'Map a raw merchant name from a bank transaction to a clean name and category.\n'
            'Categories: food, transport, shopping, entertainment, utilities, healthcare, education,\n'
            'travel, groceries, fuel, insurance, finance, other.'
        ),
    },
    {
        "key": "merchant_match",
        "prompt": (
            'Determine if merchant name pairs refer to the same business.\n'
            'For each pair, return match (bool) and confidence (0-1).'
        ),
    },
]


def upgrade() -> None:
    # ── Schema ────────────────────────────────────────────────────────────────

    op.create_table(
        "locales",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("code", sa.Text(), nullable=False, unique=True),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("currency_code", sa.Text(), nullable=False),
        sa.Column("is_default", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )

    op.create_table(
        "prompts",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("locale_id", sa.Uuid(), sa.ForeignKey("locales.id"), nullable=False),
        sa.Column("prompt_key", sa.Text(), nullable=False),
        sa.Column("system_prompt", sa.Text(), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("version", sa.Integer(), nullable=False, server_default="1"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )
    op.create_index("idx_prompts_locale_key_active", "prompts", ["locale_id", "prompt_key"],
                    postgresql_where=sa.text("is_active = true"))

    op.add_column("processing_inbox",
        sa.Column("locale_id", sa.Uuid(), sa.ForeignKey("locales.id"), nullable=True)
    )

    # ── Seed: India locale ────────────────────────────────────────────────────

    op.execute(
        sa.text(
            "INSERT INTO locales (id, code, name, currency_code, is_default) "
            "VALUES (:id, :code, :name, :currency_code, true)"
        ).bindparams(
            id=_LOCALE_IN_ID,
            code="IN",
            name="India",
            currency_code="INR",
        )
    )

    for p in _PROMPTS:
        op.execute(
            sa.text(
                "INSERT INTO prompts (id, locale_id, prompt_key, system_prompt) "
                "VALUES (:id, :locale_id, :key, :prompt)"
            ).bindparams(
                id=str(uuid.uuid4()),
                locale_id=_LOCALE_IN_ID,
                key=p["key"],
                prompt=p["prompt"].replace("{currency_code}", "INR"),
            )
        )


def downgrade() -> None:
    op.drop_column("processing_inbox", "locale_id")
    op.drop_index("idx_prompts_locale_key_active", table_name="prompts")
    op.drop_table("prompts")
    op.drop_table("locales")
