"""Journal private artifact objects and bounded transfer reservations."""

from alembic import op

revision = "0021_artifacts"
down_revision = "0020_observations"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep private manifests/provenance out of default control-only backups."""
    op.execute("""
    CREATE TABLE control.artifacts (
        artifact_id uuid PRIMARY KEY,
        token uuid NOT NULL UNIQUE,
        size_bytes bigint NOT NULL CHECK(size_bytes BETWEEN 0 AND 67108864),
        content_sha256 varchar(64) NOT NULL,
        binding_sha256 varchar(64) NOT NULL,
        state varchar(16) NOT NULL CHECK(state IN ('receiving','available','failed')),
        due_by timestamptz NOT NULL,
        delete_by timestamptz NOT NULL,
        reserved_bytes bigint NOT NULL CHECK(reserved_bytes>=0)
    );
    CREATE TABLE payload.artifacts (
        artifact_id uuid PRIMARY KEY REFERENCES control.artifacts,
        manifest jsonb NOT NULL,
        origin_metadata jsonb NOT NULL
    );
    CREATE TABLE control.artifact_streams (
        stream_id uuid PRIMARY KEY,
        due_by timestamptz NOT NULL
    );
    ALTER TABLE payload.origin_contents ALTER COLUMN data DROP NOT NULL;
    """)


def downgrade() -> None:
    """Never erase content identity or in-flight quota reservations."""
    raise RuntimeError("service_schema_downgrade_not_supported")
