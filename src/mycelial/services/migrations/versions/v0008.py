"""Retain root goals, cumulative charged units and conservative shared reservations."""

from alembic import op

revision = "0008_goals"
down_revision = "0007_approvals"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep safe authority metadata in control and opaque application references in payload."""
    op.execute("""
    CREATE TABLE control.goals (
        goal_id uuid PRIMARY KEY,
        record jsonb NOT NULL,
        inherited_limits jsonb NOT NULL,
        input_id uuid UNIQUE,
        scope_closed_at timestamptz,
        CHECK(record->'goalRef'->>'goalId'=goal_id::text)
    );
    CREATE TABLE payload.goal_inputs (
        input_id uuid PRIMARY KEY,
        input_ref jsonb NOT NULL
    );
    CREATE TABLE control.request_allocations (
        allocation_id uuid PRIMARY KEY,
        goal_id uuid NOT NULL REFERENCES control.goals,
        requester_id uuid NOT NULL,
        request_id uuid NOT NULL,
        binding_sha256 varchar(64) NOT NULL,
        record jsonb NOT NULL,
        reservation_held boolean NOT NULL DEFAULT true,
        continuation_open boolean NOT NULL DEFAULT false,
        UNIQUE(goal_id,requester_id,request_id),
        CHECK(record->>'allocationId'=allocation_id::text)
    );
    CREATE UNIQUE INDEX allocation_accepted_task ON control.request_allocations
        ((record->'acceptanceObservation'->'taskRef'))
        WHERE record->'acceptanceObservation'->>'state'='accepted';
    CREATE INDEX allocation_goal_reservations ON control.request_allocations(goal_id)
        WHERE reservation_held;
    """)


def downgrade() -> None:
    """Never erase charged units or unresolved outstanding-work evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
