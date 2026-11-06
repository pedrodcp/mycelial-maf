"""Create isolated control records and separately retained command-result payloads."""

from alembic import op

revision = "0001_services"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Create the initial foundation; the operator owns every schema/table."""
    op.execute("""
    CREATE SCHEMA payload;
    REVOKE ALL ON SCHEMA payload FROM PUBLIC;
    CREATE TABLE control.instance (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        instance_id uuid UNIQUE NOT NULL,
        kind text NOT NULL CHECK(kind IN ('agent','network')),
        owner_id uuid,
        network_id uuid NOT NULL,
        CHECK ((kind='agent') = (owner_id IS NOT NULL)),
        CHECK (kind<>'network' OR instance_id=network_id)
    );
    CREATE TABLE control.principals (
        principal_id uuid PRIMARY KEY,
        issuer varchar(2048) NOT NULL,
        subject varchar(256) NOT NULL,
        client_id varchar(256) NOT NULL,
        kind text NOT NULL CHECK(kind IN
            ('agent','network_service','network_admin','owner_human','owner_service')),
        scopes text[] NOT NULL,
        enabled boolean NOT NULL,
        owner_id uuid,
        agent_id uuid,
        network_id uuid,
        UNIQUE(issuer,subject,client_id),
        CHECK ((kind IN ('owner_human','owner_service')) = (owner_id IS NOT NULL) OR kind='agent')
    );
    CREATE TABLE control.network_authority (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        administrator_id uuid NOT NULL REFERENCES control.principals,
        service_id uuid NOT NULL REFERENCES control.principals,
        CHECK(administrator_id<>service_id)
    );
    CREATE TABLE control.storage_usage (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        control_bytes bigint NOT NULL DEFAULT 0 CHECK(control_bytes BETWEEN 0 AND 130023424),
        payload_bytes bigint NOT NULL DEFAULT 0 CHECK(payload_bytes BETWEEN 0 AND 268435456)
    );
    INSERT INTO control.storage_usage DEFAULT VALUES;
    CREATE TABLE control.proof_replay (
        receiver_id uuid NOT NULL,
        key_thumbprint varchar(43) NOT NULL,
        proof_id varchar(256) NOT NULL,
        seen_at timestamptz NOT NULL,
        valid_until timestamptz NOT NULL,
        retain_until timestamptz NOT NULL,
        logical_bytes integer NOT NULL CHECK(logical_bytes>0),
        PRIMARY KEY(receiver_id,key_thumbprint,proof_id),
        CHECK(retain_until>=valid_until),
        CHECK(retain_until>=seen_at+interval '120 seconds')
    );
    CREATE INDEX replay_expiry ON control.proof_replay(retain_until);
    CREATE TABLE control.commands (
        principal_id uuid NOT NULL REFERENCES control.principals,
        command_id uuid NOT NULL,
        body_sha256 varchar(64) NOT NULL,
        result_id uuid UNIQUE NOT NULL,
        recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        PRIMARY KEY(principal_id,command_id)
    );
    CREATE TABLE payload.command_results (
        result_id uuid PRIMARY KEY,
        body jsonb NOT NULL
    );
    """)


def downgrade() -> None:
    """Refuse destructive implicit rollback; use reviewed forward repair."""
    raise RuntimeError("service_schema_downgrade_not_supported")
