"""Store channel call metadata with the immutable result event."""

import sqlalchemy as sa
from alembic import op

revision = "b4dc07298a36"
down_revision = "e41bf230a9c7"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "outbox",
        sa.Column("fallback_allowed", sa.Boolean(), nullable=False, server_default="false"),
    )
    op.add_column("outbox", sa.Column("duration_ms", sa.Integer(), nullable=True))


def downgrade() -> None:
    op.drop_column("outbox", "duration_ms")
    op.drop_column("outbox", "fallback_allowed")
