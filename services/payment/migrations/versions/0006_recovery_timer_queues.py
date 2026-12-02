"""Select expired timers directly instead of rescanning all unfinished payments."""

import sqlalchemy as sa
from alembic import op

revision = "0006_recovery_timer_queues"
down_revision = "0005_payment_query_indexes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_index("ix_payments_recovery_candidates", "payments")
    op.create_index(
        "ix_payments_routing_due",
        "payments",
        ["next_route_at", "id"],
        postgresql_where=sa.text("status = 'routing'"),
    )
    op.create_index(
        "ix_payment_attempts_recovery_due",
        "payment_attempts",
        ["next_recovery_at", "payment_id"],
        postgresql_where=sa.text("outcome IS NULL AND next_recovery_at IS NOT NULL"),
    )
    op.create_index(
        "ix_payment_attempts_recovery_legacy",
        "payment_attempts",
        ["created_at", "payment_id"],
        postgresql_where=sa.text("outcome IS NULL AND next_recovery_at IS NULL"),
    )


def downgrade() -> None:
    op.drop_index("ix_payment_attempts_recovery_legacy", "payment_attempts")
    op.drop_index("ix_payment_attempts_recovery_due", "payment_attempts")
    op.drop_index("ix_payments_routing_due", "payments")
    op.create_index(
        "ix_payments_recovery_candidates",
        "payments",
        ["updated_at", "id"],
        postgresql_where=sa.text("status IN ('routing', 'in_progress', 'pending')"),
    )
