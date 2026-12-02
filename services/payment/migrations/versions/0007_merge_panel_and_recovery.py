"""Join the panel and recovery branches after both schema changes are applied."""

revision = "0007_merge_panel_and_recovery"
down_revision = ("0006_panel_settings", "0006_recovery_timer_queues")
branch_labels = None
depends_on = None


def upgrade() -> None:
    pass


def downgrade() -> None:
    pass
