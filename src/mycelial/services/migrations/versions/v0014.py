"""Retain inherited constraints separately from caller-supplied application input."""

from alembic import op

revision = "0014_delegation"
down_revision = "0013_recovery"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Pin provider limits at acceptance; existing tasks acquire no new authority."""
    op.execute("""
    CREATE TABLE control.task_limits (
        task_id uuid PRIMARY KEY REFERENCES control.work_tasks,
        inherited jsonb NOT NULL
    );
    CREATE INDEX work_search_parent ON control.work_searches
        ((record->'parentTaskRef'->>'taskId'));
    CREATE TABLE control.work_withdrawals (
        requester_id uuid NOT NULL, request_id uuid NOT NULL,
        withdrawn_at timestamptz NOT NULL,
        PRIMARY KEY(requester_id,request_id)
    );
    """)


def downgrade() -> None:
    """Never discard inherited restrictions or recorded child relationships."""
    raise RuntimeError("service_schema_downgrade_not_supported")
