"""Keep exact single-use approval bindings and spent claims in safe control state."""

from alembic import op

revision = "0007_approvals"
down_revision = "0006_broker"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Store only safe binding references/digests/lifecycle, never raw action parameters."""
    op.execute("""
    CREATE TABLE control.approvals (
        approval_id uuid PRIMARY KEY,
        action_id uuid UNIQUE NOT NULL,
        binding_sha256 varchar(64) NOT NULL,
        policy_activation_id uuid NOT NULL,
        policy_revision bigint NOT NULL CHECK(policy_revision>=1),
        consumed_claim_id uuid UNIQUE,
        record jsonb NOT NULL,
        CHECK(record->>'approvalId'=approval_id::text),
        CHECK(record->'binding'->>'actionId'=action_id::text),
        CHECK((record->>'state'='consumed')=(consumed_claim_id IS NOT NULL))
    );
    """)


def downgrade() -> None:
    """Never turn consumed or revoked approvals back into available authority."""
    raise RuntimeError("service_schema_downgrade_not_supported")
