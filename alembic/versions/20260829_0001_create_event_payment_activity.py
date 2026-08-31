from alembic import op
import sqlalchemy as sa


revision = "20260829_0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "event_payment_activity",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("batch_id", sa.Uuid(), nullable=False),
        sa.Column("event_id", sa.Integer(), nullable=False),
        sa.Column("payments_count", sa.Integer(), nullable=False),
        sa.Column("tickets_count", sa.Integer(), nullable=False),
        sa.Column("total_amount", sa.BigInteger(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_event_payment_activity_batch_id", "event_payment_activity", ["batch_id"])
    op.create_index("ix_event_payment_activity_event_id", "event_payment_activity", ["event_id"])


def downgrade() -> None:
    op.drop_index("ix_event_payment_activity_event_id", table_name="event_payment_activity")
    op.drop_index("ix_event_payment_activity_batch_id", table_name="event_payment_activity")
    op.drop_table("event_payment_activity")
