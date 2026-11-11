"""Retain private requester validation bindings and bounded attempt journals."""

from alembic import op

revision = "0022_validation"
down_revision = "0021_artifacts"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Keep criteria and validation metadata outside default control-only backups."""
    op.execute("""
    CREATE TABLE control.result_validations (
        validation_id uuid PRIMARY KEY,
        binding_sha256 varchar(64) NOT NULL
    );
    CREATE TABLE payload.result_validations (
        validation_id uuid PRIMARY KEY REFERENCES control.result_validations,
        record jsonb NOT NULL
    );
    """)


def downgrade() -> None:
    """Never erase validation attempt fences implicitly."""
    raise RuntimeError("service_schema_downgrade_not_supported")
