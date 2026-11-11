"""Append immutable observation provenance separately from retained origin values."""

from alembic import op

revision = "0020_observations"
down_revision = "0019_standing_goals"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Bounded bucket lookups support conservative conflict resolution."""
    op.execute("""
    CREATE TABLE control.observations (
        observation_id uuid PRIMARY KEY,
        bucket varchar(64) NOT NULL,
        record jsonb NOT NULL,
        binding_sha256 varchar(64) NOT NULL,
        source_rank integer NOT NULL CHECK (source_rank BETWEEN 0 AND 63)
    );
    CREATE INDEX observation_bucket ON control.observations(bucket);
    """)


def downgrade() -> None:
    """Never silently erase retained provenance."""
    raise RuntimeError("service_schema_downgrade_not_supported")
