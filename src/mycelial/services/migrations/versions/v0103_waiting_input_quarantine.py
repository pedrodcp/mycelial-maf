"""Remove the quarantine rows that cleanup made for a task that waited for its input."""

from alembic import op

revision = "0103_waiting_input_quarantine"
down_revision = "0102_goal_markers"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep each row whose received input has no known clock; its age stays unknown."""
    op.execute("""
    -- The 1024 bytes that each row was charged stay charged. A refund here would
    -- change a published total without a quota change that proves it.
    DELETE FROM control.retention_quarantine q USING control.work_tasks t
        WHERE q.kind='task_input' AND q.reason='source_evidence_missing'
            AND q.record_key=t.task_id::text
            AND (NOT t.input_received
                OR (t.input_collected_at IS NOT NULL AND t.input_delete_by IS NOT NULL));
    """)


def downgrade() -> None:
    """Never restore a restriction that had no cause."""
    raise RuntimeError("service_schema_downgrade_not_supported")
