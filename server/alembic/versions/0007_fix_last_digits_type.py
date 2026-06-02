"""fix last_digits column — char(4) → text to support 4 or 6 digits

Revision ID: 0007
Revises: 0006
Create Date: 2026-06-03
"""
from alembic import op

revision = "0007"
down_revision = "0006"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("ALTER TABLE cards ALTER COLUMN last_digits TYPE TEXT")


def downgrade() -> None:
    op.execute("ALTER TABLE cards ALTER COLUMN last_digits TYPE CHAR(4)")
