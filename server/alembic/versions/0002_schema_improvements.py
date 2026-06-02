"""schema improvements: persons, relationship_types, merchant_categories, card fixes

Revision ID: 0002
Revises: 0001
Create Date: 2025-06-01
"""

from alembic import op
import sqlalchemy as sa

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # ── card_network enum ─────────────────────────────────────────────────────
    op.execute("CREATE TYPE card_network AS ENUM ('visa','mastercard','amex','rupay','diners','maestro')")

    # ── relationship_types ────────────────────────────────────────────────────
    op.create_table(
        "relationship_types",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.Text(), nullable=False, unique=True),
        sa.Column("description", sa.Text()),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )
    # Seed default relationship types
    op.execute("""
        INSERT INTO relationship_types (id, name, description) VALUES
        (gen_random_uuid(), 'self',     'The primary account holder'),
        (gen_random_uuid(), 'spouse',   'Spouse or partner'),
        (gen_random_uuid(), 'parent',   'Parent'),
        (gen_random_uuid(), 'child',    'Child'),
        (gen_random_uuid(), 'sibling',  'Sibling'),
        (gen_random_uuid(), 'friend',   'Friend'),
        (gen_random_uuid(), 'other',    'Other')
    """)

    # ── merchant_categories ───────────────────────────────────────────────────
    op.create_table(
        "merchant_categories",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.Text(), nullable=False, unique=True),
        sa.Column("description", sa.Text()),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )
    op.execute("""
        INSERT INTO merchant_categories (id, name) VALUES
        (gen_random_uuid(), 'food'),
        (gen_random_uuid(), 'transport'),
        (gen_random_uuid(), 'shopping'),
        (gen_random_uuid(), 'entertainment'),
        (gen_random_uuid(), 'utilities'),
        (gen_random_uuid(), 'healthcare'),
        (gen_random_uuid(), 'education'),
        (gen_random_uuid(), 'travel'),
        (gen_random_uuid(), 'groceries'),
        (gen_random_uuid(), 'fuel'),
        (gen_random_uuid(), 'insurance'),
        (gen_random_uuid(), 'finance'),
        (gen_random_uuid(), 'other')
    """)

    # ── persons (replaces family_members) ────────────────────────────────────
    op.create_table(
        "persons",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("relationship_type_id", sa.Uuid(), sa.ForeignKey("relationship_types.id"), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )

    # Migrate existing family_members data into persons
    op.execute("""
        INSERT INTO persons (id, name, relationship_type_id, is_active, created_at)
        SELECT
            fm.id,
            fm.name,
            rt.id,
            fm.is_active,
            fm.created_at
        FROM family_members fm
        CROSS JOIN LATERAL (
            SELECT id FROM relationship_types
            WHERE name = COALESCE(
                CASE WHEN fm.relationship IN ('self','spouse','parent','child','sibling','friend') THEN fm.relationship ELSE 'other' END,
                'other'
            )
            LIMIT 1
        ) rt
    """)

    # ── update FKs from family_members → persons ──────────────────────────────
    # cards
    op.drop_constraint("cards_owner_id_fkey", "cards", type_="foreignkey")
    op.create_foreign_key("cards_owner_id_fkey", "cards", "persons", ["owner_id"], ["id"])

    # transactions.owner_id
    op.drop_constraint("transactions_owner_id_fkey", "transactions", type_="foreignkey")
    op.create_foreign_key("transactions_owner_id_fkey", "transactions", "persons", ["owner_id"], ["id"])

    # transaction_splits: rename column family_member_id → person_id
    op.alter_column("transaction_splits", "family_member_id", new_column_name="person_id")
    op.drop_constraint("transaction_splits_family_member_id_fkey", "transaction_splits", type_="foreignkey")
    op.create_foreign_key("transaction_splits_person_id_fkey", "transaction_splits", "persons", ["person_id"], ["id"])
    op.drop_index("idx_splits_member", "transaction_splits")
    op.create_index("idx_splits_person", "transaction_splits", ["person_id"])

    # ownership_rules.default_owner_id
    op.drop_constraint("ownership_rules_default_owner_id_fkey", "ownership_rules", type_="foreignkey")
    op.create_foreign_key("ownership_rules_default_owner_id_fkey", "ownership_rules", "persons", ["default_owner_id"], ["id"])

    # ownership_rule_splits: rename family_member_id → person_id
    op.alter_column("ownership_rule_splits", "family_member_id", new_column_name="person_id")
    op.drop_constraint("ownership_rule_splits_family_member_id_fkey", "ownership_rule_splits", type_="foreignkey")
    op.create_foreign_key("ownership_rule_splits_person_id_fkey", "ownership_rule_splits", "persons", ["person_id"], ["id"])

    # ── cards: last4 → last_digits + card_network enum ────────────────────────
    op.alter_column("cards", "last4", new_column_name="last_digits")
    op.execute("ALTER TABLE cards ALTER COLUMN card_network TYPE card_network USING card_network::card_network")
    op.create_check_constraint("ck_last_digits_length", "cards", "LENGTH(last_digits) IN (4, 6)")
    op.create_check_constraint("ck_last_digits_numeric", "cards", "last_digits ~ '^[0-9]+$'")

    # ── merchant_aliases: category TEXT → category_id FK ─────────────────────
    op.add_column("merchant_aliases", sa.Column("category_id", sa.Uuid(), sa.ForeignKey("merchant_categories.id")))
    op.execute("""
        UPDATE merchant_aliases ma
        SET category_id = mc.id
        FROM merchant_categories mc
        WHERE mc.name = ma.category
    """)
    # category_id nullable — some rows may not map cleanly; LLM will populate rest
    op.drop_column("merchant_aliases", "category")


def downgrade() -> None:
    op.add_column("merchant_aliases", sa.Column("category", sa.Text(), nullable=False, server_default="other"))
    op.execute("UPDATE merchant_aliases ma SET category = mc.name FROM merchant_categories mc WHERE mc.id = ma.category_id")
    op.drop_column("merchant_aliases", "category_id")

    op.drop_constraint("ck_last_digits_length", "cards", type_="check")
    op.drop_constraint("ck_last_digits_numeric", "cards", type_="check")
    op.execute("ALTER TABLE cards ALTER COLUMN card_network TYPE TEXT")
    op.alter_column("cards", "last_digits", new_column_name="last4")

    op.drop_constraint("ownership_rule_splits_person_id_fkey", "ownership_rule_splits", type_="foreignkey")
    op.alter_column("ownership_rule_splits", "person_id", new_column_name="family_member_id")
    op.create_foreign_key("ownership_rule_splits_family_member_id_fkey", "ownership_rule_splits", "family_members", ["family_member_id"], ["id"])

    op.drop_constraint("ownership_rules_default_owner_id_fkey", "ownership_rules", type_="foreignkey")
    op.create_foreign_key("ownership_rules_default_owner_id_fkey", "ownership_rules", "family_members", ["default_owner_id"], ["id"])

    op.drop_index("idx_splits_person", "transaction_splits")
    op.drop_constraint("transaction_splits_person_id_fkey", "transaction_splits", type_="foreignkey")
    op.alter_column("transaction_splits", "person_id", new_column_name="family_member_id")
    op.create_foreign_key("transaction_splits_family_member_id_fkey", "transaction_splits", "family_members", ["family_member_id"], ["id"])
    op.create_index("idx_splits_member", "transaction_splits", ["family_member_id"])

    op.drop_constraint("transactions_owner_id_fkey", "transactions", type_="foreignkey")
    op.create_foreign_key("transactions_owner_id_fkey", "transactions", "family_members", ["owner_id"], ["id"])

    op.drop_constraint("cards_owner_id_fkey", "cards", type_="foreignkey")
    op.create_foreign_key("cards_owner_id_fkey", "cards", "family_members", ["owner_id"], ["id"])

    op.drop_table("persons")
    op.drop_table("merchant_categories")
    op.drop_table("relationship_types")
    op.execute("DROP TYPE IF EXISTS card_network")
