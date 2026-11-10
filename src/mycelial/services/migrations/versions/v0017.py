"""Retain individual event associations and bounded reassessment wakeups."""

from alembic import op

revision = "0017_reassessment"
down_revision = "0016_planning"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep event payloads in the inbox; persist attempts before invoking planning."""
    op.execute("""
    CREATE TABLE control.goal_watches (
        goal_id uuid PRIMARY KEY REFERENCES control.goals(goal_id),
        interval_seconds integer NOT NULL CHECK(interval_seconds BETWEEN 1 AND 86400),
        due_at timestamptz NOT NULL
    );
    CREATE TABLE control.goal_event_sources (
        goal_id uuid NOT NULL REFERENCES control.goal_watches(goal_id),
        principal_id uuid NOT NULL REFERENCES control.principals,
        source_id varchar(256) NOT NULL,
        type_name varchar(256) NOT NULL, type_version varchar(256) NOT NULL,
        PRIMARY KEY(goal_id,principal_id,source_id,type_name,type_version)
    );
    CREATE TABLE control.goal_evaluations (
        evaluation_id uuid PRIMARY KEY, goal_id uuid NOT NULL REFERENCES control.goals(goal_id),
        holder uuid,
        state varchar(16) NOT NULL CHECK(state IN ('pending','evaluating','done')),
        claim_until timestamptz NOT NULL DEFAULT '1970-01-01T00:00:00Z',
        created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        outcome varchar(64)
    );
    CREATE UNIQUE INDEX one_pending_evaluation ON control.goal_evaluations(goal_id)
        WHERE state='pending';
    CREATE UNIQUE INDEX one_running_evaluation ON control.goal_evaluations(goal_id)
        WHERE state='evaluating';
    CREATE TABLE control.goal_events (
        receipt_id uuid NOT NULL REFERENCES control.inbox(receipt_id),
        goal_id uuid NOT NULL REFERENCES control.goals(goal_id),
        evaluation_id uuid NOT NULL REFERENCES control.goal_evaluations(evaluation_id),
        PRIMARY KEY(receipt_id,goal_id)
    );
    ALTER TABLE control.plan_runs ADD COLUMN evaluation_id uuid UNIQUE
        REFERENCES control.goal_evaluations(evaluation_id);
    ALTER TABLE control.plan_steps DROP CONSTRAINT plan_steps_operation_id_key;
    ALTER TABLE control.plan_checks DROP CONSTRAINT plan_checks_invocation_id_key;
    """)


def downgrade() -> None:
    """Never erase event deduplication, spent revisions or retained work."""
    raise RuntimeError("service_schema_downgrade_not_supported")
