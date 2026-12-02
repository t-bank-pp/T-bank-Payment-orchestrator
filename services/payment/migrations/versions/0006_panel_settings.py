"""Persist the demo configuration and each new payment's settings snapshot."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0006_panel_settings"
down_revision = "0005_payment_query_indexes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "panel_settings",
        sa.Column("id", sa.Integer(), primary_key=True),
        sa.Column("channels", postgresql.JSONB(), nullable=False),
    )
    op.add_column("payments", sa.Column("panel_settings", postgresql.JSONB(), nullable=True))


def downgrade() -> None:
    op.drop_column("payments", "panel_settings")
    op.drop_table("panel_settings")
