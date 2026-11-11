"""Retain standing renewal cursors and immutable allowance accounting."""

from alembic import op

revision = "0019_standing_goals"
down_revision = "0018_goal_outcomes"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """One policy per root goal and one record per policy interval prevent duplicate top-ups."""
    op.execute("""
    CREATE TABLE control.goal_renewal_policies (
        goal_id uuid PRIMARY KEY REFERENCES control.goals(goal_id),
        policy_ref jsonb NOT NULL, activated_at timestamptz NOT NULL,
        interval_floor bigint NOT NULL
    );
    CREATE TABLE control.goal_renewals (
        renewal_id uuid PRIMARY KEY, goal_id uuid NOT NULL REFERENCES control.goals(goal_id),
        policy_digest varchar(64) NOT NULL, interval_index bigint NOT NULL,
        record jsonb NOT NULL,
        UNIQUE(goal_id,policy_digest,interval_index)
    );
    """)


def downgrade() -> None:
    """Never erase cumulative renewal accounting."""
    raise RuntimeError("service_schema_downgrade_not_supported")
