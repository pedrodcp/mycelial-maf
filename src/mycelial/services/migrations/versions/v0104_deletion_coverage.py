"""Let the running agent see that a deletion change has no record."""

from alembic import op

revision = "0104_deletion_coverage"
down_revision = "0103_waiting_input_quarantine"
branch_labels = None
depends_on = None


def upgrade() -> None:
    """Answer only yes or no: the runtime role cannot read the retention floor tables."""
    op.execute("""
    CREATE FUNCTION control.deletion_capture_gap() RETURNS boolean
    LANGUAGE SQL STABLE SECURITY DEFINER SET search_path=pg_catalog,control AS $$
        SELECT EXISTS(SELECT FROM control.retention_health WHERE capture_gap)
            OR EXISTS(SELECT FROM control.recovery_retention_enrollment WHERE capture_gap)
            OR EXISTS(SELECT FROM control.recovery_consent_health WHERE capture_gap)
            OR EXISTS(SELECT FROM control.recovery_file_staging_health WHERE capture_gap)
            OR EXISTS(SELECT FROM control.recovery_file_floor_health WHERE capture_gap)
            OR EXISTS(SELECT FROM control.recovery_retention_floor_operations WHERE local_gap)
            OR EXISTS(SELECT FROM control.recovery_retention_records WHERE removal_gap)
            OR EXISTS(SELECT FROM control.recovery_checkpoint_bound_gaps)
    $$;
    REVOKE ALL ON FUNCTION control.deletion_capture_gap() FROM PUBLIC;
    """)


def downgrade() -> None:
    """Never hide a missing record again."""
    raise RuntimeError("service_schema_downgrade_not_supported")
