"""Retain monotonic membership observations and operator-owned compromise denials."""

from alembic import op

revision = "0004_authority"
down_revision = "0003_delivery"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Separate event hints from live permission; runtime cannot erase compromise records."""
    op.execute("""
    CREATE TABLE control.membership_observations (
        agent_id uuid PRIMARY KEY,
        revision bigint NOT NULL CHECK(revision>=0),
        state text NOT NULL CHECK(state IN
            ('unknown','requested','approved','suspended','removed')),
        blocked boolean NOT NULL DEFAULT true,
        checked_at timestamptz,
        active boolean NOT NULL DEFAULT false,
        conflict_revision bigint NOT NULL DEFAULT -1 CHECK(conflict_revision>=-1),
        reason_code varchar(64) NOT NULL,
        logical_bytes integer NOT NULL CHECK(logical_bytes>0)
    );
    CREATE TABLE control.identity_revocations (
        issuer varchar(2048) NOT NULL,
        kind text NOT NULL CHECK(kind IN ('issuer','client','proof','client_key')),
        reference varchar(256) NOT NULL,
        recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        reason_code varchar(64) NOT NULL,
        PRIMARY KEY(issuer,kind,reference)
    );
    CREATE TABLE control.membership_receivers (
        agent_id uuid PRIMARY KEY,
        control_origin varchar(2048) NOT NULL
    );
    CREATE TABLE control.membership_change_events (
        event_id uuid PRIMARY KEY,
        agent_id uuid NOT NULL,
        revision bigint NOT NULL,
        body jsonb NOT NULL,
        state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','uncertain','recorded')),
        claim uuid,
        claim_until timestamptz NOT NULL DEFAULT '-infinity',
        due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        attempt bigint NOT NULL DEFAULT 0,
        receipt jsonb,
        UNIQUE(agent_id,revision)
    );
    CREATE TABLE control.safety_command_results (
        result_id uuid PRIMARY KEY,
        body jsonb NOT NULL
    );
    CREATE TABLE control.membership_events (
        principal_id uuid NOT NULL REFERENCES control.principals,
        event_id varchar(256) NOT NULL,
        body_sha256 varchar(64) NOT NULL,
        receipt jsonb NOT NULL,
        PRIMARY KEY(principal_id,event_id)
    );
    CREATE TABLE control.membership_publishers (
        network_id uuid PRIMARY KEY,
        principal_id uuid UNIQUE NOT NULL REFERENCES control.principals,
        agent_principal_id uuid NOT NULL
    );
    """)


def downgrade() -> None:
    """Preserve denials and uncertainty; recovery requires a reviewed forward repair."""
    raise RuntimeError("service_schema_downgrade_not_supported")
