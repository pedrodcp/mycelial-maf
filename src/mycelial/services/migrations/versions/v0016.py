"""Retain spent planning attempts and stable per-step work identities."""

from alembic import op

revision = "0016_planning"
down_revision = "0015_decisions"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Separate plan content from control authority and never refund failed attempts."""
    op.execute("""
    CREATE TABLE control.plan_runs (
        attempt_id uuid PRIMARY KEY, goal_id uuid NOT NULL REFERENCES control.goals(goal_id),
        holder uuid NOT NULL, state varchar(32) NOT NULL,
        plan_id uuid NOT NULL, revision integer NOT NULL,
        complete_by timestamptz NOT NULL, method_refs jsonb NOT NULL DEFAULT '[]',
        condition_inputs jsonb NOT NULL DEFAULT '{}',
        reason varchar(64)
    );
    CREATE UNIQUE INDEX one_planning_attempt ON control.plan_runs(goal_id) WHERE state='planning';
    CREATE UNIQUE INDEX one_active_plan ON control.plan_runs(goal_id) WHERE state='active';
    CREATE TABLE payload.plan_bodies (
        attempt_id uuid PRIMARY KEY REFERENCES control.plan_runs(attempt_id), body jsonb NOT NULL
    );
    CREATE TABLE control.plan_checks (
        attempt_id uuid NOT NULL REFERENCES control.plan_runs(attempt_id),
        step_id varchar(4096) NOT NULL, invocation_id uuid UNIQUE NOT NULL,
        input_sha256 varchar(64) NOT NULL, state varchar(32) NOT NULL,
        check_invocations jsonb NOT NULL,
        PRIMARY KEY(attempt_id,step_id)
    );
    CREATE TABLE control.plan_steps (
        attempt_id uuid NOT NULL REFERENCES control.plan_runs(attempt_id),
        step_id varchar(4096) NOT NULL, operation_id uuid UNIQUE NOT NULL,
        artifact_id uuid NOT NULL, started_at timestamptz NOT NULL,
        accept_by timestamptz NOT NULL, input_due_by timestamptz NOT NULL,
        complete_by timestamptz NOT NULL, released boolean NOT NULL DEFAULT false,
        PRIMARY KEY(attempt_id,step_id)
    );
    """)


def downgrade() -> None:
    """Keep spent attempts and possibly dispatched operations across recovery."""
    raise RuntimeError("service_schema_downgrade_not_supported")
