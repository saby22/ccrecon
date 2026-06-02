"""remove bank concept — cards identify by last4+name via AI

Revision ID: 0005
Revises: 0004
Create Date: 2026-06-03
"""
from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ── cards: drop bank FK + column, add alias ───────────────────────────────
    # Drop FK constraint (Postgres names it {table}_{col}_fkey by default)
    op.execute("ALTER TABLE cards DROP CONSTRAINT IF EXISTS cards_bank_id_fkey")
    # Drop unique constraint on (bank_id, last_digits)
    op.execute("ALTER TABLE cards DROP CONSTRAINT IF EXISTS cards_bank_id_last_digits_key")
    op.execute("ALTER TABLE cards DROP COLUMN IF EXISTS bank_id")
    op.execute("ALTER TABLE cards ADD COLUMN IF NOT EXISTS alias TEXT")
    # New unique constraint: one card per owner per last4
    op.execute("""
        ALTER TABLE cards
        ADD CONSTRAINT uq_card_owner_last_digits UNIQUE (owner_id, last_digits)
    """)

    # ── transactions: drop bank_id_raw ────────────────────────────────────────
    op.execute("ALTER TABLE transactions DROP CONSTRAINT IF EXISTS transactions_bank_id_raw_fkey")
    op.execute("DROP INDEX IF EXISTS idx_txn_orphaned")
    op.execute("ALTER TABLE transactions DROP COLUMN IF EXISTS bank_id_raw")
    # Recreate orphaned index without bank_id_raw
    op.execute("""
        CREATE INDEX IF NOT EXISTS idx_txn_orphaned
        ON transactions (card_last4_raw)
        WHERE card_id IS NULL
    """)

    # ── drop bank tables (no longer needed) ───────────────────────────────────
    op.execute("DROP TABLE IF EXISTS bank_sender_ids CASCADE")
    op.execute("DROP TABLE IF EXISTS banks CASCADE")


def downgrade() -> None:
    # Intentionally not implemented — bank concept is gone
    raise NotImplementedError("Cannot restore bank concept")
