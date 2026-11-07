"""Retain original content identity and separately revocable owner control-retention consent."""

from alembic import op

revision = "0009_disclosure"
down_revision = "0008_goals"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep only bounded safe identity/digests/consent in control, raw content in payload."""
    op.execute("""
    ALTER TABLE control.approvals DROP CONSTRAINT approvals_action_id_key;
    ALTER TABLE control.approvals ADD CONSTRAINT approvals_exact_action_binding
        UNIQUE(action_id,binding_sha256);
    CREATE TABLE control.origin_contents (
        artifact_id uuid PRIMARY KEY,
        content_sha256 varchar(64) NOT NULL,
        metadata_sha256 varchar(64) NOT NULL,
        revision bigint NOT NULL CHECK(revision>=1),
        control_retention_allowed boolean NOT NULL DEFAULT false
    );
    CREATE TABLE payload.origin_contents (
        artifact_id uuid PRIMARY KEY,
        metadata jsonb NOT NULL,
        data bytea NOT NULL
    );
    CREATE TABLE control.disclosure_decisions (
        disclosure_id uuid PRIMARY KEY,
        sender_id uuid NOT NULL,
        recipient_id uuid NOT NULL,
        action_id uuid NOT NULL,
        transfer_id uuid NOT NULL,
        origin_artifact_id uuid NOT NULL REFERENCES control.origin_contents,
        request_sha256 varchar(64) NOT NULL,
        origin_revision bigint NOT NULL,
        policy_activation_id uuid NOT NULL,
        policy_revision bigint NOT NULL,
        policy_ref jsonb NOT NULL,
        approval_id uuid,
        claim_id uuid UNIQUE,
        state varchar(16) NOT NULL
            CHECK(state IN ('pending','approved','denied','revoked','expired')),
        revision bigint NOT NULL CHECK(revision>=1),
        created_at timestamptz NOT NULL,
        expires_at timestamptz NOT NULL,
        authority_ends_at timestamptz NOT NULL,
        claimed_at timestamptz,
        UNIQUE(sender_id,action_id,origin_artifact_id),
        CHECK((claim_id IS NULL)=(claimed_at IS NULL))
    );
    CREATE TABLE control.disclosure_sends (
        action_id uuid PRIMARY KEY,
        scope_id uuid NOT NULL,
        principal_id uuid NOT NULL,
        artifact_id uuid NOT NULL REFERENCES control.origin_contents,
        transfer_id uuid NOT NULL,
        recipient_id uuid NOT NULL,
        body_sha256 varchar(64) NOT NULL,
        policy_activation_id uuid NOT NULL,
        policy_revision bigint NOT NULL,
        policy_ref jsonb NOT NULL,
        approval_id uuid,
        claim_id uuid UNIQUE,
        state varchar(16) NOT NULL CHECK(state IN ('preparing','prepared','uncertain','settled')),
        outcome varchar(16) CHECK(outcome IN ('delivered','not_sent','unknown')),
        revision bigint NOT NULL CHECK(revision>=1),
        CHECK((state IN ('uncertain','settled'))=(claim_id IS NOT NULL))
    );
    CREATE TABLE payload.disclosure_sends (
        action_id uuid PRIMARY KEY,
        body jsonb NOT NULL,
        decisions jsonb
    );
    CREATE TABLE control.disclosure_offers (
        receipt_id uuid PRIMARY KEY,
        sender_id uuid NOT NULL,
        action_id uuid NOT NULL,
        offer_sha256 varchar(64) NOT NULL,
        expires_at timestamptz NOT NULL,
        UNIQUE(sender_id,action_id)
    );
    CREATE TABLE payload.disclosure_offers (
        receipt_id uuid PRIMARY KEY,
        offer jsonb NOT NULL
    );
    CREATE TABLE payload.disclosure_decisions (
        disclosure_id uuid PRIMARY KEY,
        request jsonb NOT NULL
    );
    """)


def downgrade() -> None:
    """Never remove consent revocation or original-authority evidence."""
    raise RuntimeError("service_schema_downgrade_not_supported")
