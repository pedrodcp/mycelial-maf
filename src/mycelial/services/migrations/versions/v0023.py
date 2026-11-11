"""Persist local performance evidence and per-capability rotation cursors."""

from alembic import op

revision = "0023_performance"
down_revision = "0022_validation"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Separate immutable samples from the minimal durable selection cursor."""
    op.execute("""
    CREATE TABLE control.selection_cursors (
        capability varchar(256) PRIMARY KEY,
        last_provider uuid NOT NULL
    );
    CREATE TABLE control.performance_samples (
        sample_id uuid PRIMARY KEY, lineage varchar(64) NOT NULL UNIQUE,
        binding_sha256 varchar(64) NOT NULL, record jsonb NOT NULL,
        delete_by timestamptz NOT NULL
    );
    CREATE INDEX performance_expiry ON control.performance_samples(delete_by);
    """)


def downgrade() -> None:
    """Never implicitly reset collaborator rotation or outcome history."""
    raise RuntimeError("service_schema_downgrade_not_supported")
