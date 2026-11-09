"""Persist trusted worker intent and session fences separately from application results."""

from alembic import op

revision = "0011_workers"
down_revision = "0010_work"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Retain stable job identity across runtime loss without implicitly launching again."""
    op.execute("""
    CREATE TABLE control.worker_jobs (
        job_id uuid PRIMARY KEY, task_id uuid UNIQUE NOT NULL,
        holder uuid NOT NULL, coordinator_generation bigint NOT NULL,
        session_sha256 varchar(64) NOT NULL,
        session_active boolean NOT NULL,
        job jsonb NOT NULL, session jsonb NOT NULL,
        result_id uuid NOT NULL, delete_by timestamptz NOT NULL
    );
    CREATE TABLE control.worker_evidence (
        observation_id uuid PRIMARY KEY, record jsonb NOT NULL
    );
    CREATE TABLE payload.worker_results (
        task_id uuid PRIMARY KEY, content bytea NOT NULL
    );
    """)


def downgrade() -> None:
    """Preserve possible execution and effects; never erase the fence by downgrading."""
    raise RuntimeError("service_schema_downgrade_not_supported")
