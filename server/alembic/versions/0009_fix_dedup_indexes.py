"""fix sms/email dedup index — inbox_id instead of (card_id, amount, date, merchant)

Revision ID: 0009
Revises: 0008
Create Date: 2026-06-03
"""
from alembic import op

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("DROP INDEX IF EXISTS idx_txn_dedup_sms")
    op.execute("DROP INDEX IF EXISTS idx_txn_dedup_email_alert")

    op.execute("""
        CREATE UNIQUE INDEX idx_txn_dedup_sms
        ON transactions (inbox_id)
        WHERE source = 'sms' AND inbox_id IS NOT NULL
    """)
    op.execute("""
        CREATE UNIQUE INDEX idx_txn_dedup_email_alert
        ON transactions (inbox_id)
        WHERE source = 'email_alert' AND inbox_id IS NOT NULL
    """)


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS idx_txn_dedup_sms")
    op.execute("DROP INDEX IF EXISTS idx_txn_dedup_email_alert")
    op.execute("""
        CREATE UNIQUE INDEX idx_txn_dedup_sms
        ON transactions (card_id, amount, transaction_date, merchant_raw)
        WHERE source = 'sms'
    """)
    op.execute("""
        CREATE UNIQUE INDEX idx_txn_dedup_email_alert
        ON transactions (card_id, amount, transaction_date, merchant_raw)
        WHERE source = 'email_alert'
    """)
