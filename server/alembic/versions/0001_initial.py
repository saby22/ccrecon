"""initial schema

Revision ID: 0001
Revises:
Create Date: 2025-01-01
"""

from alembic import op
import sqlalchemy as sa

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute("CREATE TYPE transaction_type AS ENUM ('debit','credit','refund','fee','interest','annual_fee','reward_redemption','gst','emi','reversal')")
    op.execute("CREATE TYPE transaction_source AS ENUM ('sms','statement','email_alert','manual')")
    op.execute("CREATE TYPE reconciliation_status AS ENUM ('unmatched','matched','statement_only','sms_only','disputed','orphaned')")
    op.execute("CREATE TYPE split_type_enum AS ENUM ('full','shared')")
    op.execute("CREATE TYPE summary_status AS ENUM ('draft','complete')")
    op.execute("CREATE TYPE email_config_type AS ENUM ('statement','transaction_alert')")

    op.create_table("banks",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("short_name", sa.Text(), nullable=False, unique=True),
        sa.Column("statement_format", sa.Text()),
        sa.Column("alert_from_email", sa.Text()),
        sa.Column("statement_from_email", sa.Text()),
        sa.Column("statement_subject_pattern", sa.Text()),
        sa.Column("statement_password_pattern", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )

    op.create_table("bank_sender_ids",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("bank_id", sa.Uuid(), sa.ForeignKey("banks.id"), nullable=False),
        sa.Column("sender_id", sa.Text(), nullable=False, unique=True),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("auto_learned", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )
    op.create_index("idx_bank_sender_active", "bank_sender_ids", ["sender_id"],
                    postgresql_where=sa.text("is_active = true"))

    op.create_table("family_members",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("name", sa.Text(), nullable=False),
        sa.Column("relationship", sa.Text(), nullable=False),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )

    op.create_table("cards",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("card_name", sa.Text(), nullable=False),
        sa.Column("bank_id", sa.Uuid(), sa.ForeignKey("banks.id"), nullable=False),
        sa.Column("last4", sa.CHAR(4), nullable=False),
        sa.Column("card_network", sa.Text(), nullable=False),
        sa.Column("billing_cycle_day", sa.Integer(), nullable=False),
        sa.Column("payment_due_day", sa.Integer(), nullable=False),
        sa.Column("owner_id", sa.Uuid(), sa.ForeignKey("family_members.id"), nullable=False),
        sa.Column("card_color", sa.Text(), nullable=False, server_default="'#2563EB'"),
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default="true"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.CheckConstraint("billing_cycle_day BETWEEN 1 AND 31", name="ck_billing_cycle_day"),
        sa.CheckConstraint("payment_due_day BETWEEN 1 AND 31", name="ck_payment_due_day"),
        sa.UniqueConstraint("bank_id", "last4"),
    )

    op.create_table("processing_inbox",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("source_type", sa.Text(), nullable=False),
        sa.Column("sender", sa.Text(), nullable=False),
        sa.Column("body", sa.Text(), nullable=False),
        sa.Column("received_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("device_id", sa.Text()),
        sa.Column("workflow_id", sa.Text()),
        sa.Column("status", sa.Text(), nullable=False, server_default="'received'"),
        sa.Column("error_message", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )
    op.create_index("idx_inbox_status", "processing_inbox", ["status"],
                    postgresql_where=sa.text("status IN ('received', 'processing')"))

    op.create_table("transactions",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("card_id", sa.Uuid(), sa.ForeignKey("cards.id")),
        sa.Column("card_last4_raw", sa.CHAR(4)),
        sa.Column("bank_id_raw", sa.Uuid(), sa.ForeignKey("banks.id")),
        sa.Column("amount", sa.Numeric(10, 2), nullable=False),
        sa.Column("merchant_raw", sa.Text(), nullable=False),
        sa.Column("merchant_clean", sa.Text()),
        sa.Column("category", sa.Text()),
        sa.Column("transaction_date", sa.Date(), nullable=False),
        sa.Column("transaction_type", sa.Text(), nullable=False),
        sa.Column("source", sa.Text(), nullable=False),
        sa.Column("owner_id", sa.Uuid(), sa.ForeignKey("family_members.id")),
        sa.Column("split_type", sa.Text()),
        sa.Column("reconciliation_status", sa.Text(), nullable=False, server_default="'unmatched'"),
        sa.Column("matched_transaction_id", sa.Uuid(), sa.ForeignKey("transactions.id")),
        sa.Column("linked_transaction_id", sa.Uuid(), sa.ForeignKey("transactions.id")),
        sa.Column("raw_text", sa.Text(), nullable=False),
        sa.Column("confidence_score", sa.Float(), server_default="1.0"),
        sa.Column("needs_review", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("is_bank_charge", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("inbox_id", sa.Uuid(), sa.ForeignKey("processing_inbox.id")),
        sa.Column("notes", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )
    op.create_index("idx_txn_card_date", "transactions", ["card_id", "transaction_date"])
    op.create_index("idx_txn_card_status_source", "transactions", ["card_id", "reconciliation_status", "source"])
    op.create_index("idx_txn_needs_review", "transactions", ["needs_review", "card_id"],
                    postgresql_where=sa.text("needs_review = true"))
    op.create_index("idx_txn_orphaned", "transactions", ["card_last4_raw", "bank_id_raw"],
                    postgresql_where=sa.text("card_id IS NULL"))
    op.create_index("idx_txn_dedup_sms", "transactions",
                    ["card_id", "amount", "transaction_date", "merchant_raw"],
                    unique=True, postgresql_where=sa.text("source = 'sms'"))
    op.create_index("idx_txn_dedup_statement", "transactions",
                    ["card_id", "amount", "transaction_date", "merchant_raw"],
                    unique=True, postgresql_where=sa.text("source = 'statement'"))
    op.create_index("idx_txn_dedup_email_alert", "transactions",
                    ["card_id", "amount", "transaction_date", "merchant_raw"],
                    unique=True, postgresql_where=sa.text("source = 'email_alert'"))

    op.create_table("transaction_splits",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("transaction_id", sa.Uuid(), sa.ForeignKey("transactions.id", ondelete="CASCADE"), nullable=False),
        sa.Column("family_member_id", sa.Uuid(), sa.ForeignKey("family_members.id"), nullable=False),
        sa.Column("ratio", sa.Numeric(3, 2), nullable=False),
        sa.Column("amount", sa.Numeric(10, 2), nullable=False),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("transaction_id", "family_member_id"),
    )
    op.create_index("idx_splits_member", "transaction_splits", ["family_member_id"])

    op.create_table("ownership_rules",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("merchant_pattern", sa.Text(), nullable=False, unique=True),
        sa.Column("default_owner_id", sa.Uuid(), sa.ForeignKey("family_members.id"), nullable=False),
        sa.Column("default_split_type", sa.Text(), nullable=False, server_default="'full'"),
        sa.Column("is_recurring", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("expected_amount", sa.Numeric(10, 2)),
        sa.Column("amount_tolerance", sa.Numeric(3, 2), server_default="0.10"),
        sa.Column("match_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("confirmed", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )

    op.create_table("ownership_rule_splits",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("rule_id", sa.Uuid(), sa.ForeignKey("ownership_rules.id", ondelete="CASCADE"), nullable=False),
        sa.Column("family_member_id", sa.Uuid(), sa.ForeignKey("family_members.id"), nullable=False),
        sa.Column("ratio", sa.Numeric(3, 2), nullable=False),
        sa.UniqueConstraint("rule_id", "family_member_id"),
    )

    op.create_table("merchant_aliases",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("merchant_raw", sa.Text(), nullable=False, unique=True),
        sa.Column("merchant_clean", sa.Text(), nullable=False),
        sa.Column("category", sa.Text(), nullable=False),
        sa.Column("sub_category", sa.Text()),
        sa.Column("is_recurring", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("hit_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("confirmed", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )
    op.create_index("idx_merchant_aliases_clean", "merchant_aliases", ["merchant_clean"])

    op.create_table("monthly_summaries",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("card_id", sa.Uuid(), sa.ForeignKey("cards.id"), nullable=False),
        sa.Column("month", sa.Date(), nullable=False),
        sa.Column("total_billed", sa.Numeric(10, 2), nullable=False, server_default="0"),
        sa.Column("total_purchases", sa.Numeric(10, 2), nullable=False, server_default="0"),
        sa.Column("total_refunds", sa.Numeric(10, 2), nullable=False, server_default="0"),
        sa.Column("total_bank_charges", sa.Numeric(10, 2), nullable=False, server_default="0"),
        sa.Column("total_rewards", sa.Numeric(10, 2), nullable=False, server_default="0"),
        sa.Column("amount_self", sa.Numeric(10, 2), nullable=False, server_default="0"),
        sa.Column("amount_others", sa.Numeric(10, 2), nullable=False, server_default="0"),
        sa.Column("amount_shared_self_portion", sa.Numeric(10, 2), nullable=False, server_default="0"),
        sa.Column("you_pay", sa.Numeric(10, 2), nullable=False, server_default="0"),
        sa.Column("status", sa.Text(), nullable=False, server_default="'draft'"),
        sa.Column("last_computed_at", sa.DateTime(timezone=True)),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.Column("updated_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("card_id", "month"),
    )

    op.create_table("statement_imports",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("card_id", sa.Uuid(), sa.ForeignKey("cards.id"), nullable=False),
        sa.Column("month", sa.Date(), nullable=False),
        sa.Column("file_path", sa.Text()),
        sa.Column("payment_due_date", sa.Date()),
        sa.Column("total_amount_due", sa.Numeric(10, 2)),
        sa.Column("minimum_amount_due", sa.Numeric(10, 2)),
        sa.Column("billing_period_start", sa.Date()),
        sa.Column("billing_period_end", sa.Date()),
        sa.Column("transactions_parsed", sa.Integer()),
        sa.Column("imported_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("card_id", "month"),
    )

    op.create_table("email_configs",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("card_id", sa.Uuid(), sa.ForeignKey("cards.id"), nullable=False),
        sa.Column("config_type", sa.Text(), nullable=False),
        sa.Column("from_address", sa.Text(), nullable=False),
        sa.Column("subject_pattern", sa.Text(), nullable=False),
        sa.Column("gmail_label", sa.Text()),
        sa.Column("attachment_pattern", sa.Text()),
        sa.Column("created_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
        sa.UniqueConstraint("card_id", "config_type"),
    )

    op.create_table("processed_emails",
        sa.Column("id", sa.Uuid(), primary_key=True),
        sa.Column("message_id", sa.Text(), nullable=False, unique=True),
        sa.Column("email_config_id", sa.Uuid(), sa.ForeignKey("email_configs.id"), nullable=False),
        sa.Column("processed_at", sa.DateTime(timezone=True), server_default=sa.func.now(), nullable=False),
    )

    op.execute("""
        CREATE OR REPLACE FUNCTION prevent_locked_transaction_update()
        RETURNS TRIGGER AS $$
        BEGIN
            IF EXISTS (
                SELECT 1 FROM monthly_summaries
                WHERE card_id = OLD.card_id
                  AND month = date_trunc('month', OLD.transaction_date)::date
                  AND status = 'complete'
            ) THEN
                RAISE EXCEPTION 'Cannot modify transaction in a closed month';
            END IF;
            RETURN NEW;
        END;
        $$ LANGUAGE plpgsql;
    """)
    op.execute("""
        CREATE TRIGGER trg_prevent_locked_txn
            BEFORE UPDATE ON transactions
            FOR EACH ROW EXECUTE FUNCTION prevent_locked_transaction_update();
    """)


def downgrade() -> None:
    op.execute("DROP TRIGGER IF EXISTS trg_prevent_locked_txn ON transactions")
    op.execute("DROP FUNCTION IF EXISTS prevent_locked_transaction_update()")
    for t in ["processed_emails", "email_configs", "statement_imports", "monthly_summaries",
              "merchant_aliases", "ownership_rule_splits", "ownership_rules", "transaction_splits",
              "transactions", "processing_inbox", "cards", "family_members", "bank_sender_ids", "banks"]:
        op.drop_table(t)
    for typ in ["email_config_type", "summary_status", "split_type_enum",
                "reconciliation_status", "transaction_source", "transaction_type"]:
        op.execute(f"DROP TYPE IF EXISTS {typ}")
