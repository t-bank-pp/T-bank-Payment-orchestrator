"""Avoid rescanning completed history on every claim, lease and reconciliation poll."""

from alembic import op

revision = "f51c3240b7ad"
down_revision = "b4dc07298a36"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # State-leading indexes also work with generic plans for bound state parameters.
    op.create_index(
        "ix_executor_attempts_state_created",
        "executor_attempts",
        ["state", "created_at", "attempt_id"],
    )
    op.create_index(
        "ix_executor_attempts_state_lease", "executor_attempts", ["state", "lease_expires_at"]
    )
    op.create_index(
        "ix_executor_attempts_state_reconcile",
        "executor_attempts",
        ["state", "next_reconcile_at", "attempt_id"],
    )


def downgrade() -> None:
    for name in ("reconcile", "lease", "created"):
        op.drop_index("ix_executor_attempts_state_" + name, "executor_attempts")
