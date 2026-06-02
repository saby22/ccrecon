"""rename card_last4_raw → card_digits_raw on transactions

Revision ID: 0011
Revises: 0010
Create Date: 2026-06-03
"""
from alembic import op

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE transactions RENAME COLUMN card_last4_raw TO card_digits_raw")
    op.execute("DROP INDEX IF EXISTS idx_txn_orphaned")
    op.execute("""
        CREATE INDEX idx_txn_orphaned
        ON transactions (card_digits_raw)
        WHERE card_id IS NULL
    """)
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
    op.execute("ALTER TABLE transactions RENAME COLUMN card_digits_raw TO card_last4_raw")
