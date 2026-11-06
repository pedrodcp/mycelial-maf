"""Retain monotonic membership observations and operator-owned compromise denials."""

import rfc8785
from alembic import op
from sqlalchemy import text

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
    CREATE TABLE payload.membership_reasons (
        agent_id uuid NOT NULL,
        revision bigint NOT NULL,
        reason jsonb NOT NULL,
        logical_bytes integer NOT NULL CHECK(logical_bytes>0),
        PRIMARY KEY(agent_id,revision)
    );
    CREATE TABLE payload.membership_change_events (
        event_id uuid PRIMARY KEY,
        body jsonb NOT NULL
    );
    CREATE TABLE control.membership_change_events (
        event_id uuid PRIMARY KEY,
        agent_id uuid NOT NULL,
        revision bigint NOT NULL,
        body_sha256 varchar(64) NOT NULL,
        state text NOT NULL DEFAULT 'pending' CHECK(state IN ('pending','uncertain','recorded')),
        claim uuid,
        claim_until timestamptz NOT NULL DEFAULT '-infinity',
        due_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        attempt bigint NOT NULL DEFAULT 0,
        receipt jsonb,
        UNIQUE(agent_id,revision)
    );
    CREATE TABLE payload.safety_command_results (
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

    # Alembic supplies one operator transaction, so a headroom/shape failure
    # rolls back schema, copied content, accounting and version together.
    connection = op.get_bind()
    connection.execute(text("SELECT singleton FROM control.storage_usage FOR UPDATE"))
    after = "00000000-0000-0000-0000-000000000000"
    while True:
        rows = list(
            connection.execute(
                text(
                    "SELECT agent_id,revision,record,logical_bytes FROM control.memberships "
                    "WHERE agent_id>CAST(:after AS uuid) ORDER BY agent_id LIMIT 100"
                ),
                {"after": after},
            ).mappings()
        )
        if not rows:
            break
        for row in rows:
            record = dict(row["record"])
            reason = record.pop("reasonCode", None)
            if not isinstance(reason, str):
                raise RuntimeError("membership_reason_migration_invalid")
            encoded = rfc8785.dumps(record)
            reason_bytes = rfc8785.dumps({"reasonCode": reason})
            accepted = connection.execute(
                text(
                    "UPDATE control.storage_usage SET "
                    "control_bytes=control_bytes+:control,payload_bytes=payload_bytes+:payload "
                    "WHERE singleton AND control_bytes+:control BETWEEN 0 AND 134217728 "
                    "AND payload_bytes+:payload BETWEEN 0 AND 268435456 RETURNING singleton"
                ),
                {"control": len(encoded) - row["logical_bytes"], "payload": len(reason_bytes)},
            ).scalar_one_or_none()
            if accepted is None:
                raise RuntimeError("membership_reason_migration_headroom_required")
            connection.execute(
                text(
                    "INSERT INTO payload.membership_reasons VALUES "
                    "(:agent,:revision,CAST(:reason AS jsonb),:size)"
                ),
                {
                    "agent": row["agent_id"],
                    "revision": row["revision"],
                    "reason": reason_bytes.decode(),
                    "size": len(reason_bytes),
                },
            )
            connection.execute(
                text(
                    "UPDATE control.memberships SET record=CAST(:record AS jsonb),"
                    "logical_bytes=:size "
                    "WHERE agent_id=:agent"
                ),
                {"agent": row["agent_id"], "record": encoded.decode(), "size": len(encoded)},
            )
        after = str(rows[-1]["agent_id"])


def downgrade() -> None:
    """Preserve denials and uncertainty; recovery requires a reviewed forward repair."""
    raise RuntimeError("service_schema_downgrade_not_supported")
