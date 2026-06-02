"""add index for time-window dedup query

Revision ID: 0010
Revises: 0009
Create Date: 2026-06-03
"""
from alembic import op

revision = "0010"
down_revision = "0009"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("""
        CREATE INDEX idx_txn_dedup_window
        ON transactions (card_id, source, created_at)
    """)


def downgrade() -> None:
    op.execute("DROP INDEX IF EXISTS idx_txn_dedup_window")
