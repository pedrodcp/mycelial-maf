"""Add bounded delivery records, node disk telemetry and coordinator fencing."""

from alembic import op

revision = "0003_delivery"
down_revision = "0002_directory"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Separate payload from safe lifecycle/dedup records; keep telemetry operator-owned."""
    op.execute("""
    ALTER TABLE control.storage_usage DROP CONSTRAINT storage_usage_control_bytes_check;
    ALTER TABLE control.storage_usage ADD CHECK(control_bytes BETWEEN 0 AND 134217728);
    CREATE TABLE control.storage_pressure (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        used_percent integer NOT NULL CHECK(used_percent BETWEEN 0 AND 100),
        observed_at timestamptz NOT NULL
    );
    CREATE TABLE control.event_sources (
        principal_id uuid NOT NULL REFERENCES control.principals,
        source_id varchar(256) NOT NULL,
        type_name varchar(256) NOT NULL,
        type_version varchar(256) NOT NULL,
        payload_schema jsonb NOT NULL,
        PRIMARY KEY(principal_id,source_id,type_name,type_version)
    );
    CREATE TABLE control.delivery_usage (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        inbox integer NOT NULL DEFAULT 0 CHECK(inbox BETWEEN 0 AND 10000),
        outbox integer NOT NULL DEFAULT 0 CHECK(outbox BETWEEN 0 AND 10000),
        receipt_sequence bigint NOT NULL DEFAULT 0 CHECK(receipt_sequence>=0)
    );
    INSERT INTO control.delivery_usage DEFAULT VALUES;
    CREATE TABLE control.delivery_publishers (
        principal_id uuid PRIMARY KEY REFERENCES control.principals,
        inbox integer NOT NULL DEFAULT 0 CHECK(inbox BETWEEN 0 AND 1000),
        outbox integer NOT NULL DEFAULT 0 CHECK(outbox BETWEEN 0 AND 1000)
    );
    CREATE TABLE control.coordinator (
        singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
        holder uuid,
        generation bigint NOT NULL DEFAULT 0 CHECK(generation>=0),
        expires_at timestamptz NOT NULL DEFAULT '-infinity'
    );
    INSERT INTO control.coordinator DEFAULT VALUES;
    CREATE TABLE payload.deliveries (id uuid PRIMARY KEY, body jsonb NOT NULL);
    CREATE TABLE control.inbox (
        receipt_id uuid PRIMARY KEY REFERENCES payload.deliveries,
        principal_id uuid NOT NULL REFERENCES control.principals,
        channel text NOT NULL CHECK(channel IN ('event','message')),
        source_id varchar(256) NOT NULL,
        external_id varchar(256) NOT NULL,
        body_sha256 varchar(64) NOT NULL,
        receipt jsonb NOT NULL,
        sequence bigint UNIQUE NOT NULL,
        state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','processed')),
        claim_generation bigint NOT NULL DEFAULT 0,
        claim_until timestamptz NOT NULL DEFAULT '-infinity',
        UNIQUE(principal_id,channel,source_id,external_id)
    );
    CREATE INDEX inbox_due ON control.inbox(sequence) WHERE state='pending';
    CREATE TABLE control.outbox (
        intent_id uuid PRIMARY KEY REFERENCES payload.deliveries,
        principal_id uuid NOT NULL REFERENCES control.principals,
        body_sha256 varchar(64) NOT NULL,
        state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','uncertain','recorded')),
        due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        claim_generation bigint NOT NULL DEFAULT 0,
        claim_until timestamptz NOT NULL DEFAULT '-infinity',
        attempt_generation bigint NOT NULL DEFAULT 0,
        receipt jsonb
    );
    CREATE INDEX outbox_due ON control.outbox(due_at,intent_id) WHERE state<>'recorded';
    """)


def downgrade() -> None:
    """Require forward repair; never delete pending or uncertain work implicitly."""
    raise RuntimeError("service_schema_downgrade_not_supported")
