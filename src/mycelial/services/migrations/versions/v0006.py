"""Retain one immutable private action intent and non-reclaimable dispatch claim."""

from alembic import op

revision = "0006_broker"
down_revision = "0005_policy"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep parameters/results in payload; control-only restore cannot redispatch."""
    op.execute("""
    CREATE TABLE control.broker_actions (
        action_id uuid PRIMARY KEY,
        job_id uuid NOT NULL,
        task_id uuid NOT NULL,
        operation_id uuid NOT NULL,
        generation bigint NOT NULL CHECK(generation>=1),
        action_key_sha256 varchar(64) NOT NULL,
        request_sha256 varchar(64) NOT NULL,
        body_sha256 varchar(64) NOT NULL,
        claim_id uuid UNIQUE,
        claimed_at timestamptz,
        state varchar(16) NOT NULL DEFAULT 'recorded'
            CHECK(state IN ('recorded','uncertain','settled')),
        result_sha256 varchar(64),
        UNIQUE(task_id,operation_id,action_key_sha256),
        CHECK((claim_id IS NULL)=(claimed_at IS NULL)),
        CHECK(state='recorded' OR claim_id IS NOT NULL)
    );
    CREATE TABLE payload.broker_actions (
        action_id uuid PRIMARY KEY,
        body jsonb NOT NULL,
        result jsonb
    );
    """)


def downgrade() -> None:
    """Never remove dispatch evidence or make an uncertain action reusable."""
    raise RuntimeError("service_schema_downgrade_not_supported")
