"""drop unique constraint on (owner_id, last_digits) — same person can have two cards ending in same digits

Revision ID: 0008
Revises: 0007
Create Date: 2026-06-03
"""
from alembic import op

revision = "0008"
down_revision = "0007"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE cards DROP CONSTRAINT IF EXISTS uq_card_owner_last_digits")


def downgrade() -> None:
    op.execute("ALTER TABLE cards ADD CONSTRAINT uq_card_owner_last_digits UNIQUE (owner_id, last_digits)")
