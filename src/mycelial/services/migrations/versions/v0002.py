"""Add network-owned membership, directory metadata and immutable capability bodies."""

from alembic import op

revision = "0002_directory"
down_revision = "0001_services"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep trusted identity bindings separate from enrollment and advertisements."""
    op.execute("""
    CREATE UNIQUE INDEX one_agent_principal ON control.principals(agent_id)
        WHERE kind='agent';
    CREATE TABLE control.publication_usage (
        principal_id uuid PRIMARY KEY REFERENCES control.principals,
        control_bytes bigint NOT NULL DEFAULT 0 CHECK(control_bytes BETWEEN 0 AND 4194304),
        payload_bytes bigint NOT NULL DEFAULT 0 CHECK(payload_bytes BETWEEN 0 AND 16777216)
    );
    CREATE TABLE control.memberships (
        agent_id uuid PRIMARY KEY,
        principal_id uuid UNIQUE NOT NULL REFERENCES control.principals,
        owner_id uuid NOT NULL,
        network_id uuid NOT NULL,
        state text NOT NULL CHECK(state IN ('requested','approved','suspended','removed')),
        revision bigint NOT NULL CHECK(revision>=1),
        record jsonb NOT NULL,
        logical_bytes integer NOT NULL CHECK(logical_bytes>0)
    );
    CREATE INDEX membership_state ON control.memberships(state,agent_id);
    CREATE TABLE control.directory_entries (
        agent_id uuid PRIMARY KEY REFERENCES control.memberships,
        revision bigint NOT NULL CHECK(revision>=0),
        record jsonb NOT NULL,
        logical_bytes integer NOT NULL CHECK(logical_bytes>0)
    );
    CREATE INDEX directory_filters ON control.directory_entries USING gin(record jsonb_path_ops);
    CREATE TABLE control.capabilities (
        agent_id uuid NOT NULL REFERENCES control.memberships,
        name text NOT NULL,
        version text NOT NULL,
        sha256 varchar(64) NOT NULL,
        logical_bytes integer NOT NULL CHECK(logical_bytes>0),
        PRIMARY KEY(agent_id,name,version),
        UNIQUE(agent_id,name,version,sha256)
    );
    CREATE TABLE payload.capability_bodies (
        agent_id uuid NOT NULL,
        name text NOT NULL,
        version text NOT NULL,
        sha256 varchar(64) NOT NULL,
        body jsonb NOT NULL,
        logical_bytes integer NOT NULL CHECK(logical_bytes>0),
        PRIMARY KEY(agent_id,name,version,sha256),
        FOREIGN KEY(agent_id,name,version,sha256)
            REFERENCES control.capabilities(agent_id,name,version,sha256)
    );
    """)


def downgrade() -> None:
    """Require reviewed forward repair instead of destructive directory rollback."""
    raise RuntimeError("service_schema_downgrade_not_supported")
