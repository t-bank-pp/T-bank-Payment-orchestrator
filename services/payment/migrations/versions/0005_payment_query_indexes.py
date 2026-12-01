"""Index payment correlation lookup and the unfinished-payment recovery queue."""

import sqlalchemy as sa
from alembic import op

revision = "0005_payment_query_indexes"
down_revision = "0004_payment_routing"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_index("ix_outbox_message_key", "outbox", ["message_key"])
    op.create_index(
        "ix_payments_recovery_candidates",
        "payments",
        ["updated_at", "id"],
        postgresql_where=sa.text("status IN ('routing', 'in_progress', 'pending')"),
    )


def downgrade() -> None:
    op.drop_index("ix_payments_recovery_candidates", "payments")
    op.drop_index("ix_outbox_message_key", "outbox")
