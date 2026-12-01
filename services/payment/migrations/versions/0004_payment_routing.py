"""Persist routing health, observations and recovery schedules."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "0004_payment_routing"
down_revision = "0003_payment_refinements"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "payments",
        sa.Column(
            "routing_decision",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    op.add_column("payments", sa.Column("next_route_at", sa.DateTime(timezone=True)))
    for name, type_, default, nullable in [
        ("stats_at", sa.DateTime(timezone=True), None, True),
        ("technical_failure", sa.Boolean(), "false", False),
        ("fallback_allowed", sa.Boolean(), "false", False),
        ("duration_ms", sa.BigInteger(), None, True),
        ("recovery_count", sa.Integer(), "0", False),
        ("next_recovery_at", sa.DateTime(timezone=True), None, True),
    ]:
        op.add_column(
            "payment_attempts", sa.Column(name, type_, server_default=default, nullable=nullable)
        )
    op.create_index("ix_payment_attempts_stats_at", "payment_attempts", ["stats_at"])
    op.create_index(
        "ix_payment_attempts_channel_stats",
        "payment_attempts",
        ["channel_id", "stats_at", "attempt_id"],
    )
    op.add_column(
        "inbox",
        sa.Column(
            "delivery_metadata",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    op.create_table(
        "channel_health",
        sa.Column("channel_id", sa.String(32), primary_key=True),
        sa.Column("reset_at", sa.DateTime(timezone=True)),
        sa.Column("opened_until", sa.DateTime(timezone=True)),
        sa.Column("probe_attempt_id", sa.Uuid()),
        sa.Column("probe_until", sa.DateTime(timezone=True)),
    )
    op.execute("INSERT INTO channel_health(channel_id) VALUES ('A'), ('B'), ('C')")


def downgrade() -> None:
    op.drop_table("channel_health")
    op.drop_column("inbox", "delivery_metadata")
    op.drop_index("ix_payment_attempts_channel_stats", "payment_attempts")
    op.drop_index("ix_payment_attempts_stats_at", "payment_attempts")
    for name in (
        "next_recovery_at",
        "recovery_count",
        "duration_ms",
        "fallback_allowed",
        "technical_failure",
        "stats_at",
    ):
        op.drop_column("payment_attempts", name)
    op.drop_column("payments", "next_route_at")
    op.drop_column("payments", "routing_decision")
