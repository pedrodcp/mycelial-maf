"""Fence decision attempts and retain uncertain execution across runtime restarts."""

from alembic import op

revision = "0015_decisions"
down_revision = "0014_delegation"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep safe job/session metadata separate from transient decision inputs/results."""
    op.execute("""
    CREATE TABLE control.decision_jobs (
        job_id uuid PRIMARY KEY, holder uuid NOT NULL,
        session_sha256 varchar(64) NOT NULL,
        job jsonb NOT NULL, session jsonb NOT NULL,
        occupied boolean NOT NULL, outcome varchar(32) NOT NULL,
        worker_instance varchar(256)
    );
    CREATE INDEX decision_jobs_occupied ON control.decision_jobs (occupied);
    """)


def downgrade() -> None:
    """Never erase possibly active workers or spent invocation identities."""
    raise RuntimeError("service_schema_downgrade_not_supported")
