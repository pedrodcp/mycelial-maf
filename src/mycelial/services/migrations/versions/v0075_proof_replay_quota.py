"""Measure the existing replay share of the live control quota."""

from alembic import op

revision = "0075_proof_replay_quota"
down_revision = "0074_accounting_changes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Classify existing proof charges without changing live usage or replay records."""
    op.execute("""
        ALTER TABLE control.storage_usage ADD COLUMN proof_replay_bytes bigint
            NOT NULL DEFAULT 0 CHECK(proof_replay_bytes BETWEEN 0 AND control_bytes);
        LOCK TABLE control.proof_replay IN SHARE MODE;
        UPDATE control.storage_usage SET proof_replay_bytes=(
            SELECT coalesce(sum(logical_bytes),0) FROM control.proof_replay
        ) WHERE singleton;
        """)


def downgrade() -> None:
    """Keep the measured replay share once the source uses business quota evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
