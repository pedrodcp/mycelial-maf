"""Retain exact owner decisions for distinct network configuration copies."""

from alembic import op

revision = "0028_configuration_claims"
down_revision = "0027_control_backup_views"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep body identity, original action and policy epoch immutable to the runtime."""
    op.execute("""
    CREATE TABLE control.configuration_claims (
        claim_id uuid PRIMARY KEY,
        recipient_principal_id uuid NOT NULL REFERENCES control.principals,
        action_id uuid NOT NULL,
        body_id uuid NOT NULL REFERENCES control.definitions(body_id),
        request_sha256 varchar(64) NOT NULL,
        policy_activation_id uuid NOT NULL REFERENCES control.definition_activations,
        policy_revision bigint NOT NULL CHECK(policy_revision>0),
        policy_ref jsonb NOT NULL,
        approval_id uuid REFERENCES control.approvals,
        authority_ends_at timestamptz NOT NULL,
        created_at timestamptz NOT NULL,
        history_delete_by timestamptz NOT NULL,
        record jsonb NOT NULL,
        UNIQUE(recipient_principal_id,action_id),
        CHECK(authority_ends_at>created_at),
        CHECK(history_delete_by>created_at),
        CHECK(jsonb_typeof(record)='object'),
        CHECK(record->>'claimId'=claim_id::text),
        CHECK(record->>'actionId'=action_id::text),
        CHECK(record->>'recipientPrincipalId'=recipient_principal_id::text)
    );
    REVOKE ALL ON control.configuration_claims FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never discard consumed configuration consent or its exact action binding."""
    raise RuntimeError("service_schema_downgrade_not_supported")
