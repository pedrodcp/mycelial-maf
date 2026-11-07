"""Retain immutable owner definition references separately from private bodies."""

from alembic import op

revision = "0005_policy"
down_revision = "0004_authority"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Add bounded-accounted definitions and serialised activation history."""
    op.execute("""
    CREATE TABLE control.definitions (
        name varchar(256) NOT NULL,
        version varchar(256) NOT NULL,
        sha256 varchar(64) NOT NULL,
        kind varchar(32) NOT NULL,
        body_id uuid UNIQUE NOT NULL,
        PRIMARY KEY(name,version)
    );
    CREATE TABLE payload.definition_bodies (
        body_id uuid PRIMARY KEY,
        registration jsonb NOT NULL
    );
    CREATE TABLE control.activation_slots (
        slot varchar(300) PRIMARY KEY,
        revision bigint NOT NULL CHECK(revision>=1),
        activation_id uuid NOT NULL
    );
    CREATE TABLE control.definition_activations (
        activation_id uuid PRIMARY KEY,
        record jsonb NOT NULL
    );
    CREATE INDEX definition_activation_identity ON control.definition_activations
        ((record->>'kind'),(record->'definitionRef'->>'sha256'),
         ((record->>'revision')::bigint));
    """)


def downgrade() -> None:
    """Never erase revoked authority or silently reactivate a replaced definition."""
    raise RuntimeError("service_schema_downgrade_not_supported")
