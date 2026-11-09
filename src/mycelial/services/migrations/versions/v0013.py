"""Retain checkpoint integrity, original jobs and reconciliation decisions."""

from alembic import op

revision = "0013_recovery"
down_revision = "0012_scheduling"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Preserve old job fences while the single current task job advances."""
    op.execute("""
    CREATE TABLE control.worker_history (
        job_id uuid PRIMARY KEY, task_id uuid NOT NULL, job jsonb NOT NULL, session jsonb NOT NULL
    );
    CREATE TABLE control.worker_checkpoints (
        checkpoint_id uuid PRIMARY KEY, task_id uuid NOT NULL, job_id uuid NOT NULL,
        record jsonb NOT NULL, input_sha256 varchar(64) NOT NULL,
        ledger_sha256 varchar(64) NOT NULL, profile_sha256 varchar(64) NOT NULL,
        delete_by timestamptz NOT NULL, consumed boolean NOT NULL DEFAULT false
    );
    CREATE TABLE payload.worker_checkpoints (
        checkpoint_id uuid PRIMARY KEY, content bytea NOT NULL
    );
    CREATE TABLE control.recovery_decisions (
        decision_id uuid PRIMARY KEY, task_id uuid NOT NULL, record jsonb NOT NULL,
        created_at timestamptz NOT NULL
    );
    CREATE INDEX recovery_task_decisions ON control.recovery_decisions(task_id,created_at DESC);
    CREATE TABLE control.action_reconciliations (
        action_id uuid PRIMARY KEY, request_sha256 varchar(64) NOT NULL, receipt jsonb NOT NULL
    );
    """)


def downgrade() -> None:
    """Never remove evidence or restore a consumed checkpoint."""
    raise RuntimeError("service_schema_downgrade_not_supported")
