"""add public_key to devices, add registration_tokens table

Revision ID: 0012
Revises: 0011
Create Date: 2026-06-03
"""
import sqlalchemy as sa
from alembic import op

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Add public_key to devices — nullable initially to not break existing rows
    op.execute("ALTER TABLE devices ADD COLUMN IF NOT EXISTS public_key TEXT")

    op.create_table(
        "registration_tokens",
        sa.Column("id", sa.Uuid, primary_key=True),
        sa.Column("person_id", sa.Uuid, sa.ForeignKey("persons.id"), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("used", sa.Boolean, nullable=False, server_default="false"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )
    op.create_index("idx_reg_tokens_person", "registration_tokens", ["person_id"])


def downgrade() -> None:
    op.drop_table("registration_tokens")
    op.execute("ALTER TABLE devices DROP COLUMN IF EXISTS public_key")
