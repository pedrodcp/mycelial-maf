"""Retain pinned root-check invocations and requester-side goal work controls."""

from alembic import op

revision = "0018_goal_outcomes"
down_revision = "0017_reassessment"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep raw check inputs transient and preserve uncertain remote work across restarts."""
    op.execute("""
    CREATE TABLE control.goal_check_runs (
        evaluation_id uuid PRIMARY KEY, goal_id uuid NOT NULL REFERENCES control.goals(goal_id),
        holder uuid NOT NULL, goal_revision bigint NOT NULL,
        input_sha256 varchar(64) NOT NULL, checks jsonb NOT NULL,
        invocations jsonb NOT NULL, evidence_refs jsonb NOT NULL,
        complete_by timestamptz NOT NULL, valid_until timestamptz NOT NULL,
        state varchar(16) NOT NULL CHECK(state IN ('evaluating','complete','interrupted')),
        outcomes jsonb NOT NULL DEFAULT '[]', checked_at timestamptz,
        created_at timestamptz NOT NULL DEFAULT clock_timestamp()
    );
    CREATE UNIQUE INDEX one_goal_check_run ON control.goal_check_runs(goal_id)
        WHERE state='evaluating';
    CREATE INDEX goal_check_evidence ON control.goal_check_runs(goal_id,input_sha256,created_at);
    CREATE TABLE control.goal_work (
        action_id uuid PRIMARY KEY REFERENCES control.work_attempts(action_id),
        record jsonb NOT NULL, provider_revision bigint,
        provider_sha256 varchar(64), withdraw_message jsonb, cancel_message jsonb
    );
    """)


def downgrade() -> None:
    """Never erase a checked outcome, cancellation intent or uncertain request."""
    raise RuntimeError("service_schema_downgrade_not_supported")
